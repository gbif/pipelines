package org.gbif.pipelines.spark.export;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.spark_partition_id;
import static org.apache.spark.sql.functions.udf;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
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
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.LongType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.gbif.pipelines.core.config.model.ParquetExportConfig;

/**
 * Writes several tables that share a key so that they are <i>co-ranged</i>: file {@code part-0000N}
 * of each table holds the rows of the same key range, sorted by the key, so a reader joining two
 * tables, or looking a key up in all of them, opens one file of each.
 *
 * <p>The key ranges are found once, from the keys alone ({@link #ranges}): Spark's {@link
 * Dataset#repartitionByRange} cuts them into ranges of about {@code recordsPerFile} keys, and the
 * lowest key of each range is kept as its bound. Each table is then written on its own ({@link
 * #write}): every row is given the number of its range (a binary search over the bounds), the rows
 * are shuffled on that number and sorted by it and the key, and Spark writes one directory per
 * range ({@code partitionBy}), whose file is then moved to {@code part-0000N}. Each table shuffles
 * only its own, flat columns, and nothing is cached. A range with no rows in a table has no file in
 * it.
 */
@Slf4j
public final class CoRangedWriter {

  /** e.g. part-00012-0c5b...-c000.zstd.parquet: range 12 */
  private static final Pattern PART = Pattern.compile("^part-(\\d+)-.*\\.parquet$");

  /** The column, and the directories while a table is written, that hold the range number. */
  private static final String RANGE = "export_range";

  private CoRangedWriter() {}

  /** What was written for one table. */
  @Value
  @Builder
  public static class WrittenTable {
    String directory;
    long rows;

    /** Range number -> file name, rows and key bounds, for the ranges with rows. */
    Map<Integer, FileInfo> files;
  }

  /** One file of a table, with the lowest and highest key in it (from the Parquet statistics). */
  @Value
  public static class FileInfo {
    String file;
    long rows;
    Object minKey;
    Object maxKey;
  }

  /**
   * The ranges of the keys. {@code bounds[i]} is the lowest key of range {@code i + 1}; range 0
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
   * Cuts the keys into ranges of about {@code recordsPerFile} keys: the keys alone are range
   * partitioned by Spark and the lowest key of each partition becomes a bound. {@code keys} is a
   * frame of the key column, {@code count} the number of non-null keys.
   */
  public static Ranges ranges(
      Dataset<Row> keys, String keyColumn, long count, ParquetExportConfig config) {
    long perFile = Math.max(1, config.getRecordsPerFile());
    int partitions = (int) Math.max(1, (count + perFile - 1) / perFile);
    if (partitions == 1) {
      return new Ranges(new Object[0]);
    }
    List<Row> lowest =
        keys.where(col(keyColumn).isNotNull())
            .repartitionByRange(partitions, col(keyColumn))
            .groupBy(spark_partition_id().as("p"))
            .agg(min(col(keyColumn)).as("lowest"))
            .orderBy(col("lowest"))
            .collectAsList();
    Object[] bounds = new Object[Math.max(0, lowest.size() - 1)];
    for (int i = 1; i < lowest.size(); i++) {
      bounds[i - 1] = lowest.get(i).get(1);
    }
    log.info("{} keys cut into {} ranges", count, bounds.length + 1);
    return new Ranges(bounds);
  }

  /**
   * Writes the table under {@code <root>/<directory>}, one file per range with rows, sorted by the
   * key, then {@code rowNumber} when the table has it. Rows without a key are dropped.
   */
  public static WrittenTable write(
      SparkSession spark,
      ParquetExportConfig config,
      String root,
      String directory,
      String keyColumn,
      Ranges ranges,
      Dataset<Row> rows) {
    String path = root + "/" + directory;
    String staging = root + "/_staging_" + directory;
    DataType keyType = rows.schema().apply(keyColumn).dataType();
    log.warn(
        "DEBUG {} {} bounds {}", directory, keyType, java.util.Arrays.toString(ranges.getBounds()));
    Column range = rangeOf(ranges, keyType).apply(col(keyColumn));
    List<Column> order = new ArrayList<>(List.of(col(RANGE), col(keyColumn)));
    if (Arrays.asList(rows.columns()).contains(ExportTerms.ROW_NUMBER)) {
      order.add(col(ExportTerms.ROW_NUMBER));
    }

    DataFrameWriter<Row> writer =
        rows.where(col(keyColumn).isNotNull())
            .withColumn(RANGE, range)
            .repartition(ranges.count(), col(RANGE))
            .sortWithinPartitions(order.toArray(new Column[0]))
            .write()
            .mode(SaveMode.Overwrite)
            .partitionBy(RANGE);
    parquetOptions(writer, config, rows.schema()).parquet(staging);

    Configuration conf = spark.sparkContext().hadoopConfiguration();
    int moved = moveRanges(conf, staging, path);
    if (moved == 0) {
      // no rows: one empty file, for the schema
      rows.limit(0)
          .write()
          .mode(SaveMode.Overwrite)
          .option("compression", config.getCompression())
          .parquet(path);
    }
    return describe(conf, directory, path, keyColumn);
  }

  /**
   * The Parquet options of every export file: compression, row group size and the bloom filters of
   * the columns configured in {@link ParquetExportConfig#getBloomFilterColumns()}.
   */
  static DataFrameWriter<Row> parquetOptions(
      DataFrameWriter<Row> writer, ParquetExportConfig config, StructType schema) {
    writer
        .option("compression", config.getCompression())
        .option("parquet.block.size", Long.toString(config.getRowGroupBytes()));
    for (String column : bloomFilterColumns(config, schema)) {
      writer.option("parquet.bloom.filter.enabled#" + column, "true");
    }
    return writer;
  }

  /** The columns of the schema that get a bloom filter. */
  static List<String> bloomFilterColumns(ParquetExportConfig config, StructType schema) {
    List<String> columns = new ArrayList<>();
    if (config.getBloomFilterColumns() == null) {
      return columns;
    }
    for (StructField f : schema.fields()) {
      if (f.dataType() instanceof ArrayType) {
        continue;
      }
      for (String c : config.getBloomFilterColumns()) {
        if (f.name().equals(c) || f.name().endsWith("_" + c)) {
          columns.add(f.name());
          break;
        }
      }
    }
    return columns;
  }

  /**
   * The range number of a key, for the key's type. Two lambdas, not two references to the same
   * method: serialized method references with different types can be confused when deserialized.
   */
  private static UserDefinedFunction rangeOf(Ranges ranges, DataType keyType) {
    if (keyType instanceof LongType) {
      return udf((UDF1<Long, Integer>) k -> ranges.rangeOf(k), DataTypes.IntegerType);
    }
    if (keyType instanceof StringType) {
      return udf((UDF1<String, Integer>) k -> ranges.rangeOf(k), DataTypes.IntegerType);
    }
    throw new IllegalArgumentException("Keys of type " + keyType + " are not supported");
  }

  /**
   * Moves the file of each range directory ({@code <staging>/export_range=N/part-...}) to {@code
   * <path>/part-0000N-...} and deletes the staging directory. Returns the number of files moved.
   */
  private static int moveRanges(Configuration conf, String staging, String path) {
    try {
      Path from = new Path(staging);
      Path to = new Path(path);
      FileSystem fs = from.getFileSystem(conf);
      if (fs.exists(to)) {
        fs.delete(to, true);
      }
      fs.mkdirs(to);
      int moved = 0;
      for (FileStatus dir : fs.listStatus(from)) {
        String name = dir.getPath().getName();
        if (!dir.isDirectory() || !name.startsWith(RANGE + "=")) {
          continue;
        }
        int rangeNumber = Integer.parseInt(name.substring(RANGE.length() + 1));
        int n = 0;
        for (FileStatus file : fs.listStatus(dir.getPath())) {
          String fileName = file.getPath().getName();
          if (!fileName.endsWith(".parquet") || fileName.startsWith(".")) {
            continue;
          }
          // part-00007-<uuid>.c000.zstd.parquet -> part-<range>-<uuid>.c000.zstd.parquet; a range
          // is written by one task, so it has one file unless spark.sql.files.maxRecordsPerFile is
          // set
          String rest = fileName.substring(fileName.indexOf('-', 5));
          String target = String.format("part-%05d%s%s", rangeNumber, n == 0 ? "" : "-" + n, rest);
          if (!fs.rename(file.getPath(), new Path(to, target))) {
            throw new IOException("Could not move " + file.getPath() + " to " + to);
          }
          n++;
          moved++;
        }
      }
      fs.delete(from, true);
      fs.create(new Path(to, "_SUCCESS"), true).close();
      return moved;
    } catch (IOException e) {
      throw new IllegalStateException("Could not move the ranges of " + staging, e);
    }
  }

  /**
   * Lists the files of a written table with their rows and key bounds, from the Parquet footers.
   */
  static WrittenTable describe(
      Configuration conf, String directory, String path, String keyColumn) {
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
        try (ParquetFileReader reader =
            ParquetFileReader.open(HadoopInputFile.fromStatus(s, conf))) {
          long rows = reader.getRecordCount();
          if (rows == 0) {
            // Spark writes one empty file when a table has no rows at all: keep it for the schema
            continue;
          }
          Object min = null;
          Object max = null;
          for (BlockMetaData block : reader.getFooter().getBlocks()) {
            for (ColumnChunkMetaData c : block.getColumns()) {
              Statistics<?> st = c.getStatistics();
              if (!c.getPath().toDotString().equals(keyColumn)
                  || st == null
                  || !st.hasNonNullValue()) {
                continue;
              }
              min = lower(min, value(st.genericGetMin()));
              max = higher(max, value(st.genericGetMax()));
            }
          }
          files.put(
              Integer.parseInt(m.group(1)), new FileInfo(s.getPath().getName(), rows, min, max));
          total += rows;
        }
      }
    } catch (IOException e) {
      throw new IllegalStateException("Could not list the files of " + path, e);
    }
    return WrittenTable.builder().directory(directory).rows(total).files(files).build();
  }

  private static Object value(Object stat) {
    return stat instanceof Binary ? ((Binary) stat).toStringUsingUTF8() : stat;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static Object lower(Object a, Object b) {
    return a == null || ((Comparable) b).compareTo(a) < 0 ? b : a;
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static Object higher(Object a, Object b) {
    return a == null || ((Comparable) b).compareTo(a) > 0 ? b : a;
  }
}
