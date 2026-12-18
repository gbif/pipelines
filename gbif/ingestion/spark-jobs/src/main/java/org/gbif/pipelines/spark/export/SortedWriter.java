package org.gbif.pipelines.spark.export;

import static org.apache.spark.sql.functions.col;

import java.io.IOException;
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
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.gbif.pipelines.core.config.model.ParquetExportConfig;

/**
 * Writes a table sorted by its key: Spark cuts the rows into {@code files} key ranges ({@link
 * Dataset#repartitionByRange}), sorts each by the key (then {@code rowNumber}) and writes one file
 * per range, numbered in key order: {@code part-00000} holds the lowest keys. Each table is cut on
 * its own, so file N of two tables need not hold the same keys; a reader looking a key up opens the
 * file whose key bounds (from the Parquet statistics, also in the manifest) hold it, and reads one
 * row group of it.
 */
@Slf4j
public final class SortedWriter {

  /** e.g. part-00012-0c5b...-c000.zstd.parquet: file 12 */
  private static final Pattern PART = Pattern.compile("^part-(\\d+)-.*\\.parquet$");

  private SortedWriter() {}

  /** What was written for one table. */
  @Value
  @Builder
  public static class WrittenTable {
    String directory;
    long rows;

    /** File number -> file name, rows and key bounds, for the files with rows. */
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

  /** The number of files for a table of the records of {@code keyCount} keys. */
  public static int fileCount(long keyCount, ParquetExportConfig config) {
    long perFile = Math.max(1, config.getRecordsPerFile());
    return (int) Math.max(1, (keyCount + perFile - 1) / perFile);
  }

  /**
   * Writes the table under {@code <root>/<directory>} in about {@code files} files, sorted by the
   * key, then {@code rowNumber} when the table has it. Rows without a key are dropped.
   */
  public static WrittenTable write(
      SparkSession spark,
      ParquetExportConfig config,
      String root,
      String directory,
      String keyColumn,
      int files,
      Dataset<Row> rows) {
    String path = root + "/" + directory;
    String staging = root + "/_staging_" + directory;
    List<Column> order = new ArrayList<>(List.of(col(keyColumn)));
    if (Arrays.asList(rows.columns()).contains(ExportTerms.ROW_NUMBER)) {
      order.add(col(ExportTerms.ROW_NUMBER));
    }

    DataFrameWriter<Row> writer =
        rows.where(col(keyColumn).isNotNull())
            .repartitionByRange(Math.max(1, files), col(keyColumn))
            .sortWithinPartitions(order.toArray(new Column[0]))
            .write()
            .mode(SaveMode.Overwrite);
    parquetOptions(writer, config, rows.schema()).parquet(staging);

    Configuration conf = spark.sparkContext().hadoopConfiguration();
    move(conf, staging, path);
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
   * Moves the files Spark wrote to {@code <staging>} to {@code <path>}, numbered in the order of
   * their partitions, which is key order ({@code part-00000-<rest>}, {@code part-00001-<rest>},
   * ...), and deletes the staging directory. A table with no rows keeps Spark's one empty file, for
   * the schema.
   */
  private static void move(Configuration conf, String staging, String path) {
    try {
      Path from = new Path(staging);
      Path to = new Path(path);
      FileSystem fs = from.getFileSystem(conf);
      if (fs.exists(to)) {
        fs.delete(to, true);
      }
      fs.mkdirs(to);
      List<String> names = new ArrayList<>();
      for (FileStatus file : fs.listStatus(from)) {
        String name = file.getPath().getName();
        if (name.endsWith(".parquet") && PART.matcher(name).matches()) {
          names.add(name);
        }
      }
      // part-00007-<uuid>-c000...: by partition, then by the file of a partition (c000, c001)
      names.sort(null);
      int n = 0;
      for (String name : names) {
        String rest = name.substring(name.indexOf('-', 5));
        String target = String.format("part-%05d%s", n++, rest);
        if (!fs.rename(new Path(from, name), new Path(to, target))) {
          throw new IOException("Could not move " + name + " to " + to);
        }
      }
      fs.delete(from, true);
      fs.create(new Path(to, "_SUCCESS"), true).close();
    } catch (IOException e) {
      throw new IllegalStateException("Could not move the files of " + staging, e);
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
