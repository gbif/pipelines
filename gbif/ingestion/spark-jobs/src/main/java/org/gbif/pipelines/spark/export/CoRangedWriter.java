package org.gbif.pipelines.spark.export;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.Builder;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.spark.Partitioner;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.ParquetExportConfig;
import scala.Tuple2;

/**
 * Writes several tables that share a key so that they are <i>co-ranged</i>: the key space is cut
 * into ranges once, from the keys of the main table, and every table is written with one file per
 * range, sorted by the key. File {@code part-0000N} of each table holds the rows of the same keys,
 * so a reader joining two tables, or looking a key up in all of them, opens one file of each.
 *
 * <p>The ranges are found from a sample of the keys (the rows of the main table are not read), then
 * each table takes one shuffle: {@code repartitionAndSortWithinPartitions} with a partitioner on
 * the range bounds, which partitions and sorts in the same pass. Rows with equal keys keep the
 * order of a second column when one is given (e.g. the row number of an extension row).
 *
 * <p>A range with no rows in a table has no file in that table; the file names keep the range
 * number, so the files of one range still match across tables.
 */
@Slf4j
public final class CoRangedWriter {

  /** e.g. part-00012-0c5b...-c000.zstd.parquet: range 12 */
  private static final Pattern PART = Pattern.compile("^part-(\\d+)-.*\\.parquet$");

  /** Samples taken per range to place the bounds. */
  private static final int SAMPLES_PER_RANGE = 200;

  private CoRangedWriter() {}

  /** One table of the export. */
  @Value
  @Builder
  public static class Table {
    /** Subdirectory of the export root, e.g. occurrence */
    String directory;

    Dataset<Row> rows;

    /** Column to order rows of equal key by, null for none. */
    String orderColumn;
  }

  /** What was written for one table. */
  @Value
  @Builder
  public static class WrittenTable {
    String directory;
    long rows;

    /** Range number -> file name and rows, for the ranges with rows. */
    Map<Integer, FileInfo> files;
  }

  @Value
  public static class FileInfo {
    String file;
    long rows;
  }

  /**
   * The ranges of the keys. {@code bounds[i]} is the first key of range {@code i + 1}; range 0
   * holds every key below {@code bounds[0]}.
   */
  @Value
  public static class Ranges implements Serializable {
    private static final long serialVersionUID = 1L;
    Object[] bounds;

    public int count() {
      return bounds.length + 1;
    }

    /** The range of a key: the number of bounds at or below it. */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public int rangeOf(Object key) {
      int lo = 0;
      int hi = bounds.length;
      while (lo < hi) {
        int mid = (lo + hi) >>> 1;
        if (((Comparable) bounds[mid]).compareTo(key) <= 0) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      return lo;
    }
  }

  /**
   * Cuts the keys into ranges of about {@code recordsPerRange} keys, from a sample. {@code keys} is
   * a single column frame of the main table's keys, without nulls.
   */
  public static Ranges ranges(Dataset<Row> keys, long keyCount, long recordsPerRange) {
    int count = (int) Math.max(1, (keyCount + recordsPerRange - 1) / Math.max(1, recordsPerRange));
    if (count == 1) {
      return new Ranges(new Object[0]);
    }
    double fraction = Math.min(1.0, (double) count * SAMPLES_PER_RANGE / keyCount);
    List<Object> sample = new ArrayList<>();
    for (Row r : keys.sample(false, fraction, 42).collectAsList()) {
      sample.add(r.get(0));
    }
    sample.sort(KeyComparator.INSTANCE::compareKeys);

    List<Object> bounds = new ArrayList<>();
    for (int i = 1; i < count && !sample.isEmpty(); i++) {
      Object bound =
          sample.get((int) Math.min(sample.size() - 1, (long) i * sample.size() / count));
      if (bounds.isEmpty()
          || KeyComparator.INSTANCE.compareKeys(bounds.get(bounds.size() - 1), bound) < 0) {
        bounds.add(bound);
      }
    }
    log.info("{} keys cut into {} ranges", keyCount, bounds.size() + 1);
    return new Ranges(bounds.toArray());
  }

  /**
   * Writes the table under {@code <root>/<directory>}, one file per range with rows, sorted by the
   * key and the order column. Rows without a key are dropped.
   */
  public static WrittenTable write(
      SparkSession spark,
      ParquetExportConfig config,
      String root,
      String keyColumn,
      Ranges ranges,
      Table table) {

    Dataset<Row> rows = table.getRows();
    int keyIndex = rows.schema().fieldIndex(keyColumn);
    int orderIndex =
        table.getOrderColumn() == null ? -1 : rows.schema().fieldIndex(table.getOrderColumn());

    JavaPairRDD<Tuple2<Object, Object>, Row> keyed =
        rows.toJavaRDD()
            .filter(r -> !r.isNullAt(keyIndex))
            .mapToPair(
                r ->
                    new Tuple2<>(
                        new Tuple2<>(r.get(keyIndex), orderIndex < 0 ? null : r.get(orderIndex)),
                        r));

    JavaRDD<Row> sorted =
        keyed
            .repartitionAndSortWithinPartitions(
                new RangePartitioner(ranges), KeyComparator.INSTANCE)
            .values();

    String path = root + "/" + table.getDirectory();
    spark
        .createDataFrame(sorted, rows.schema())
        .write()
        .mode(SaveMode.Overwrite)
        .option("compression", config.getCompression())
        .option("parquet.block.size", Long.toString(config.getRowGroupBytes()))
        .parquet(path);

    return describe(spark.sparkContext().hadoopConfiguration(), table.getDirectory(), path);
  }

  /** Lists the files of a written table with their rows, read from the Parquet footers. */
  static WrittenTable describe(Configuration conf, String directory, String path) {
    Map<Integer, FileInfo> files = new TreeMap<>();
    long total = 0;
    try {
      Path dir = new Path(path);
      FileSystem fs = dir.getFileSystem(conf);
      for (FileStatus s : fs.listStatus(dir)) {
        Matcher m = PART.matcher(s.getPath().getName());
        if (!m.matches()) {
          continue;
        }
        long rows;
        try (ParquetFileReader reader =
            ParquetFileReader.open(HadoopInputFile.fromStatus(s, conf))) {
          rows = reader.getRecordCount();
        }
        if (rows == 0) {
          // Spark writes one empty file when a table has no rows at all: keep it for the schema
          continue;
        }
        files.put(Integer.parseInt(m.group(1)), new FileInfo(s.getPath().getName(), rows));
        total += rows;
      }
    } catch (IOException e) {
      throw new IllegalStateException("Could not list the files of " + path, e);
    }
    return WrittenTable.builder().directory(directory).rows(total).files(files).build();
  }

  /** Sends a (key, order) pair to the range of its key. */
  static class RangePartitioner extends Partitioner {
    private static final long serialVersionUID = 1L;
    private final Ranges ranges;

    RangePartitioner(Ranges ranges) {
      this.ranges = ranges;
    }

    @Override
    public int numPartitions() {
      return ranges.count();
    }

    @Override
    @SuppressWarnings("unchecked")
    public int getPartition(Object key) {
      return ranges.rangeOf(((Tuple2<Object, Object>) key)._1());
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof RangePartitioner
          && Arrays.equals(((RangePartitioner) other).ranges.getBounds(), ranges.getBounds());
    }

    @Override
    public int hashCode() {
      return Arrays.hashCode(ranges.getBounds());
    }
  }

  /** Orders (key, order) pairs by the key, then the order column, nulls first. */
  static class KeyComparator implements Comparator<Tuple2<Object, Object>>, Serializable {
    private static final long serialVersionUID = 1L;
    static final KeyComparator INSTANCE = new KeyComparator();

    @Override
    public int compare(Tuple2<Object, Object> a, Tuple2<Object, Object> b) {
      int c = compareKeys(a._1(), b._1());
      return c != 0 ? c : compareKeys(a._2(), b._2());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    int compareKeys(Object a, Object b) {
      if (a == null || b == null) {
        return a == null ? (b == null ? 0 : -1) : 1;
      }
      return ((Comparable) a).compareTo(b);
    }
  }
}
