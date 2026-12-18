package org.gbif.pipelines.spark.export;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.ParquetExportConfig;

/**
 * The occurrence export of a large dataset cut by country, so a reader interested in one country
 * reads only that country's records:
 *
 * <pre>
 *   parquet_export/country/&lt;countryCode&gt;/        UNKNOWN for records without a country
 *     _export.json                             the country's tables, files and rows
 *     _SUCCESS                                 written once every table of the country is done
 *     occurrence/, verbatim/, multimedia/, ext_&lt;extension&gt;/
 * </pre>
 *
 * <p>Each table holds the same columns as the table of the whole export, sorted by gbifID (then
 * {@code rowNumber}), in files of at most {@code recordsPerFile} rows ({@code part-00000.parquet},
 * {@code part-00001.parquet}, ...). The files of different tables are not co-ranged. The cuts are
 * made from the tables already written, read back, so the records are not interpreted again.
 */
@Slf4j
public final class CountryCuts {

  public static final String DIRECTORY = "country";
  public static final String UNKNOWN = "UNKNOWN";

  /** The partition column while a table is written. */
  private static final String COUNTRY = "export_country";

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private CountryCuts() {}

  /**
   * Cuts the written tables of an occurrence export at {@code root} by country. Returns country
   * code -> records.
   */
  public static Map<String, Long> write(
      SparkSession spark, ParquetExportConfig config, String root, Collection<String> tables) {
    long start = System.currentTimeMillis();
    Configuration conf = spark.sparkContext().hadoopConfiguration();
    String base = root + "/" + DIRECTORY;
    ParquetExport.deleteIfExists(spark, base);

    Dataset<Row> occurrence = spark.read().parquet(root + "/" + ParquetExport.OCCURRENCE);
    Column country = coalesce(col("countryCode"), lit(UNKNOWN));
    Dataset<Row> countries = occurrence.select(col(ParquetExport.GBIF_ID), country.as(COUNTRY));

    // country -> table -> files
    Map<String, Map<String, List<String[]>>> files = new TreeMap<>();
    for (String table : tables) {
      Dataset<Row> rows = spark.read().parquet(root + "/" + table);
      Dataset<Row> cut =
          table.equals(ParquetExport.OCCURRENCE)
              ? rows.withColumn(COUNTRY, country)
              : rows.join(countries, ParquetExport.GBIF_ID);
      List<Column> order = new ArrayList<>(List.of(col(COUNTRY), col(ParquetExport.GBIF_ID)));
      if (Arrays.asList(rows.columns()).contains(ExportTerms.ROW_NUMBER)) {
        order.add(col(ExportTerms.ROW_NUMBER));
      }
      String staging = base + "/_staging_" + table;
      // one task per country, so each country's rows are written in order
      DataFrameWriter<Row> writer =
          cut.repartition(col(COUNTRY))
              .sortWithinPartitions(order.toArray(new Column[0]))
              .write()
              .mode(SaveMode.Overwrite)
              .partitionBy(COUNTRY)
              .option("maxRecordsPerFile", Long.toString(config.getRecordsPerFile()));
      CoRangedWriter.parquetOptions(writer, config, rows.schema()).parquet(staging);
      move(conf, staging, base, table, files);
    }

    Map<String, Long> counts = new TreeMap<>();
    try {
      FileSystem fs = new Path(base).getFileSystem(conf);
      for (Map.Entry<String, Map<String, List<String[]>>> c : files.entrySet()) {
        Path dir = new Path(base, c.getKey());
        ObjectNode manifest = MAPPER.createObjectNode();
        manifest.put("name", ParquetExport.OCCURRENCE);
        manifest.put("version", ParquetExport.VERSION);
        manifest.put("countryCode", c.getKey());
        manifest.put("key", ParquetExport.GBIF_ID);
        manifest.put("sortedBy", ParquetExport.GBIF_ID);
        ObjectNode tableNodes = manifest.putObject("tables");
        for (Map.Entry<String, List<String[]>> t : c.getValue().entrySet()) {
          ObjectNode tn = tableNodes.putObject(t.getKey());
          ArrayNode fileNodes = tn.putArray("files");
          long rows = 0;
          for (String[] f : t.getValue()) {
            long n = Long.parseLong(f[1]);
            fileNodes.addObject().put("file", f[0]).put("rows", n);
            rows += n;
          }
          tn.put("rows", rows);
          if (t.getKey().equals(ParquetExport.OCCURRENCE)) {
            counts.put(c.getKey(), rows);
          }
        }
        try (OutputStream out = fs.create(new Path(dir, ParquetExport.MANIFEST), true)) {
          out.write(
              MAPPER
                  .writerWithDefaultPrettyPrinter()
                  .writeValueAsString(manifest)
                  .getBytes(StandardCharsets.UTF_8));
        }
        fs.create(new Path(dir, ParquetExport.SUCCESS), true).close();
      }
    } catch (IOException e) {
      throw new IllegalStateException("Could not finish the country cuts of " + root, e);
    }
    log.info(
        "Cut the export {} into {} countries in {} secs",
        root,
        counts.size(),
        (System.currentTimeMillis() - start) / 1000);
    return counts;
  }

  /**
   * Moves {@code <staging>/export_country=XX/part-...} to {@code
   * <base>/XX/<table>/part-0000N.parquet} in the order Spark wrote them, and deletes the staging
   * directory.
   */
  private static void move(
      Configuration conf,
      String staging,
      String base,
      String table,
      Map<String, Map<String, List<String[]>>> files) {
    try {
      Path from = new Path(staging);
      FileSystem fs = from.getFileSystem(conf);
      for (FileStatus dir : fs.listStatus(from)) {
        String name = dir.getPath().getName();
        if (!dir.isDirectory() || !name.startsWith(COUNTRY + "=")) {
          continue;
        }
        String countryCode = name.substring(COUNTRY.length() + 1);
        Path to = new Path(new Path(base, countryCode), table);
        fs.mkdirs(to);
        List<FileStatus> parts = new ArrayList<>();
        for (FileStatus file : fs.listStatus(dir.getPath())) {
          String fileName = file.getPath().getName();
          if (fileName.endsWith(".parquet") && !fileName.startsWith(".")) {
            parts.add(file);
          }
        }
        // part-00003-<uuid>.c000, .c001...: the order the task wrote them in
        parts.sort((a, b) -> a.getPath().getName().compareTo(b.getPath().getName()));
        List<String[]> written =
            files
                .computeIfAbsent(countryCode, k -> new TreeMap<>())
                .computeIfAbsent(table, k -> new ArrayList<>());
        for (FileStatus part : parts) {
          long rows;
          try (ParquetFileReader reader =
              ParquetFileReader.open(HadoopInputFile.fromStatus(part, conf))) {
            rows = reader.getRecordCount();
          }
          String target = String.format("part-%05d.parquet", written.size());
          if (!fs.rename(part.getPath(), new Path(to, target))) {
            throw new IOException("Could not move " + part.getPath() + " to " + to);
          }
          written.add(new String[] {target, Long.toString(rows)});
        }
      }
      fs.delete(from, true);
    } catch (IOException e) {
      throw new IllegalStateException("Could not move the country cuts of " + staging, e);
    }
  }
}
