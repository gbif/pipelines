package org.gbif.pipelines.spark.export;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.trim;
import static org.apache.spark.sql.functions.upper;
import static org.apache.spark.sql.functions.when;

import java.util.Collection;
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
 * of the whole export, written with Spark's {@code partitionBy}, unsorted, in files of at most
 * {@code recordsPerFile} rows. A dataset of a single country gets no cuts: they would copy the
 * export. The rows are distributed with a REBALANCE hint, as the country splits of {@code
 * CountrySplitUtil} on feature/1533-typed-parquet-structs, so a large country is written by several
 * tasks, not one. The cuts are made from the tables already written, read back, so the records are
 * not interpreted again.
 */
@Slf4j
public final class CountryCuts {

  public static final String DIRECTORY = "country";
  public static final String UNKNOWN = "UNKNOWN";

  /** The partition column, in the directory names. */
  public static final String COUNTRY = "export_country";

  private CountryCuts() {}

  /**
   * Cuts the written tables of an occurrence export at {@code root} by country, when its records
   * are in more than one country. Returns country code -> records either way.
   */
  public static Map<String, Long> write(
      SparkSession spark, ParquetExportConfig config, String root, Collection<String> tables) {
    long start = System.currentTimeMillis();
    String base = root + "/" + DIRECTORY;
    Column code = upper(trim(col("countryCode")));
    Column country = coalesce(when(code.notEqual(lit("")), code), lit(UNKNOWN));
    Dataset<Row> countries =
        spark
            .read()
            .parquet(root + "/" + ParquetExport.OCCURRENCE)
            .select(col(ParquetExport.GBIF_ID), country.as(COUNTRY));

    Map<String, Long> counts = new TreeMap<>();
    countries
        .groupBy(COUNTRY)
        .count()
        .collectAsList()
        .forEach(r -> counts.put(r.getString(0), r.getLong(1)));
    if (counts.size() < 2) {
      log.info("The export {} has records of {} only, it is not cut by country", root, counts);
      return counts;
    }

    for (String table : tables) {
      Dataset<Row> rows = spark.read().parquet(root + "/" + table);
      Dataset<Row> cut =
          table.equals(ParquetExport.OCCURRENCE)
              ? rows.withColumn(COUNTRY, country)
              : rows.join(countries, ParquetExport.GBIF_ID);
      // REBALANCE rather than repartition: grouping by country alone puts all of a large
      // country's rows in one task; with adaptive execution REBALANCE splits such partitions into
      // tasks of about spark.sql.adaptive.advisoryPartitionSizeInBytes, still giving few files per
      // country. The hint needs the expression: Spark 3.5 doesn't unwrap a Column passed to hint().
      ParquetExport.parquet(cut.hint("rebalance", col(COUNTRY).expr()), config)
          .partitionBy(COUNTRY)
          .parquet(base + "/" + table);
    }

    log.info(
        "Cut the export {} into {} countries in {} secs",
        root,
        counts.size(),
        (System.currentTimeMillis() - start) / 1000);
    return counts;
  }
}
