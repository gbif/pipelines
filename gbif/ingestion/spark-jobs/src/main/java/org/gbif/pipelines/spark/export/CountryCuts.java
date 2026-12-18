package org.gbif.pipelines.spark.export;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.ParquetExportConfig;

/**
 * The occurrence export of a large dataset partitioned by country, so a reader interested in one
 * country reads only that country's records:
 *
 * <pre>
 *   parquet_export/country/&lt;table&gt;/export_country=&lt;CC&gt;/part-*.parquet
 * </pre>
 *
 * <p>{@code UNKNOWN} for records without a country. Each table holds the same columns as the table
 * of the whole export, written with Spark's {@code partitionBy}: each country is written by one
 * task, sorted by gbifID (then {@code rowNumber}), in files of at most {@code recordsPerFile} rows
 * whose names sort in key order. The cuts are made from the tables already written, read back, so
 * the records are not interpreted again.
 */
@Slf4j
public final class CountryCuts {

  public static final String DIRECTORY = "country";
  public static final String UNKNOWN = "UNKNOWN";

  /** The partition column, in the directory names. */
  public static final String COUNTRY = "export_country";

  private CountryCuts() {}

  /**
   * Cuts the written tables of an occurrence export at {@code root} by country. Returns country
   * code -> records.
   */
  public static Map<String, Long> write(
      SparkSession spark, ParquetExportConfig config, String root, Collection<String> tables) {
    long start = System.currentTimeMillis();
    String base = root + "/" + DIRECTORY;
    Column country = coalesce(col("countryCode"), lit(UNKNOWN));
    Dataset<Row> countries =
        spark
            .read()
            .parquet(root + "/" + ParquetExport.OCCURRENCE)
            .select(col(ParquetExport.GBIF_ID), country.as(COUNTRY));

    for (String table : tables) {
      Dataset<Row> rows = spark.read().parquet(root + "/" + table);
      Dataset<Row> cut =
          table.equals(ParquetExport.OCCURRENCE)
              ? rows.withColumn(COUNTRY, country)
              : rows.join(countries, ParquetExport.GBIF_ID);
      Column[] order = ParquetExport.sortOrder(rows, ParquetExport.GBIF_ID);
      Column[] countryOrder = new Column[order.length + 1];
      countryOrder[0] = col(COUNTRY);
      System.arraycopy(order, 0, countryOrder, 1, order.length);
      // one task per country, so each country's rows are written in order
      ParquetExport.parquet(
              cut.repartition(col(COUNTRY)).sortWithinPartitions(countryOrder), config)
          .partitionBy(COUNTRY)
          .option("maxRecordsPerFile", Long.toString(config.getRecordsPerFile()))
          .parquet(base + "/" + table);
    }

    Map<String, Long> counts = new TreeMap<>();
    List<Row> byCountry =
        spark
            .read()
            .parquet(base + "/" + ParquetExport.OCCURRENCE)
            .groupBy(COUNTRY)
            .count()
            .collectAsList();
    byCountry.forEach(r -> counts.put(r.getString(0), r.getLong(1)));
    log.info(
        "Cut the export {} into {} countries in {} secs",
        root,
        counts.size(),
        (System.currentTimeMillis() - start) / 1000);
    return counts;
  }
}
