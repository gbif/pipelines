package org.gbif.pipelines.spark.export;

import java.io.IOException;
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
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.ParquetExportConfig;

/**
 * Writes several tables that share a key so that they are <i>co-ranged</i>: file {@code part-0000N}
 * of each table holds the rows of the same keys, sorted by the key, so a reader joining two tables,
 * or looking a key up in all of them, opens one file of each.
 *
 * <p>It uses standard Spark only. The source records are range partitioned once on the key ({@link
 * Dataset#repartitionByRange}), sorted within each partition and checkpointed ({@link #range}).
 * Every table is then derived from that dataset with narrow transformations only (select, map,
 * explode), which keep the partitions and the order within them, and is written as it is: Spark
 * names each file after its partition, so the file numbers match across tables. A partition with no
 * rows in a table has no file in that table.
 */
@Slf4j
public final class CoRangedWriter {

  /** e.g. part-00012-0c5b...-c000.zstd.parquet: range 12 */
  private static final Pattern PART = Pattern.compile("^part-(\\d+)-.*\\.parquet$");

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
   * Range partitions the records on the key into about {@code count / recordsPerFile} partitions,
   * sorts each partition by the key and checkpoints the result, so that every table derived from it
   * sees the same partitions. Records without a key are dropped.
   */
  public static <T> Dataset<T> range(
      Dataset<T> records, Column key, long count, ParquetExportConfig config) {
    long perFile = Math.max(1, config.getRecordsPerFile());
    int partitions = (int) Math.max(1, (count + perFile - 1) / perFile);
    log.info("{} keys cut into {} ranges", count, partitions);
    // localCheckpoint keeps the rows as serialized UnsafeRows and keeps the partitioning; a
    // Dataset cache (persist) would rebuild the deeply nested records as columnar batches, which
    // is several times slower
    return records
        .where(key.isNotNull())
        .repartitionByRange(partitions, key)
        .sortWithinPartitions(key)
        .localCheckpoint(true);
  }

  /**
   * Writes the rows, as they are partitioned and ordered, under {@code <root>/<directory>}. The
   * rows must come from a dataset made by {@link #range} through narrow transformations only.
   */
  public static WrittenTable write(
      SparkSession spark,
      ParquetExportConfig config,
      String root,
      String directory,
      String keyColumn,
      Dataset<Row> rows) {
    String path = root + "/" + directory;
    rows.write()
        .mode(SaveMode.Overwrite)
        .option("compression", config.getCompression())
        .option("parquet.block.size", Long.toString(config.getRowGroupBytes()))
        .parquet(path);
    return describe(spark.sparkContext().hadoopConfiguration(), directory, path, keyColumn);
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
