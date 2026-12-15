package org.gbif.pipelines.spark.util;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.trim;
import static org.apache.spark.sql.functions.upper;
import static org.apache.spark.sql.functions.when;
import static org.gbif.pipelines.spark.Directories.COUNTRY_SPLITS_OCCURRENCE;
import static org.gbif.pipelines.spark.Directories.COUNTRY_SPLITS_OCCURRENCE_TEMP;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;

import java.io.IOException;
import java.util.Set;
import java.util.TreeSet;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils;
import org.gbif.pipelines.core.config.model.CountrySplitConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.schema.ParquetSchemas;

/**
 * Writes the {@code simple_occurrence} of an attempt split by uppercased {@code
 * location.countryCode}, one Parquet directory per country:
 *
 * <pre>
 *   &lt;attempt&gt;/country_splits/occurrence/US
 *   &lt;attempt&gt;/country_splits/occurrence/ES
 *   &lt;attempt&gt;/country_splits/occurrence/UNKNOWN
 * </pre>
 *
 * Every country directory holds the full Occurrence schema and a schema descriptor. The complete
 * {@code simple_occurrence} is kept alongside the splits.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class CountrySplitUtil {

  private static final String SPLIT_COLUMN = "_country_split";
  private static final String SUCCESS_MARKER = "_SUCCESS";

  /**
   * Writes country splits of the attempt if country splits are configured and {@code
   * simple_occurrence} has more records than the threshold. Otherwise removes splits left by an
   * earlier run of the attempt, so they never go stale.
   *
   * @param attemptPath {@code <outputPath>/<datasetKey>/<attempt>}
   * @return the country directory names written, empty if not split
   */
  public static Set<String> writeIfOverThreshold(
      SparkSession spark, PipelinesConfig config, String attemptPath) throws IOException {

    Path attempt = new Path(attemptPath);
    FileSystem fs = attempt.getFileSystem(spark.sparkContext().hadoopConfiguration());
    Path splitRoot = new Path(attempt, COUNTRY_SPLITS_OCCURRENCE);

    CountrySplitConfig splitConfig = config.getCountrySplitConfig();
    if (splitConfig != null) {
      // Parquet count is answered from the footers
      long records = spark.read().parquet(new Path(attempt, SIMPLE_OCCURRENCE).toString()).count();
      if (records > splitConfig.getThreshold()) {
        log.info(
            "{} has {} records, over {}, writing country splits",
            attemptPath,
            records,
            splitConfig.getThreshold());
        return writeCountrySplits(spark, attempt, splitConfig.getUnknownCountryDir());
      }
    }

    if (fs.exists(splitRoot)) {
      log.info("Removing country splits {}, the dataset is no longer split", splitRoot);
      fs.delete(splitRoot, true);
    }
    return Set.of();
  }

  /**
   * Writes the {@code simple_occurrence} of the attempt split by uppercased {@code
   * location.countryCode}, one Parquet directory per country under {@value
   * org.gbif.pipelines.spark.Directories#COUNTRY_SPLITS_OCCURRENCE}. Replaces earlier splits of the
   * attempt.
   *
   * @return the country directory names written
   */
  public static Set<String> writeCountrySplits(
      SparkSession spark, Path attempt, String unknownCountryDir) throws IOException {

    FileSystem fs = attempt.getFileSystem(spark.sparkContext().hadoopConfiguration());
    Path splitRoot = new Path(attempt, COUNTRY_SPLITS_OCCURRENCE);
    Path temp = new Path(attempt, COUNTRY_SPLITS_OCCURRENCE_TEMP);

    // one pass: Spark writes <temp>/_country_split=XX/, and leaves the split column out of the
    // files, so each directory has exactly the Occurrence schema
    countrySplitFrame(
            spark.read().parquet(new Path(attempt, SIMPLE_OCCURRENCE).toString()),
            unknownCountryDir)
        .write()
        .mode(SaveMode.Overwrite)
        .partitionBy(SPLIT_COLUMN)
        .parquet(temp.toString());

    // rename _country_split=XX to XX
    fs.delete(splitRoot, true);
    if (!fs.mkdirs(splitRoot)) {
      throw new IOException("Could not create " + splitRoot);
    }
    Set<String> countries = new TreeSet<>();
    String prefix = SPLIT_COLUMN + "=";
    for (FileStatus status : fs.listStatus(temp)) {
      String name = status.getPath().getName();
      if (!status.isDirectory() || !name.startsWith(prefix)) {
        continue;
      }
      String country = ExternalCatalogUtils.unescapePathName(name.substring(prefix.length()));
      Path target = new Path(splitRoot, country);
      if (!fs.rename(status.getPath(), target)) {
        throw new IOException("Could not move " + status.getPath() + " to " + target);
      }
      fs.create(new Path(target, SUCCESS_MARKER), true).close();
      ParquetSchemas.writeDescriptor(
          spark, target.toString(), ParquetSchemas.Published.OCCURRENCE_SCHEMA);
      countries.add(country);
    }
    fs.delete(temp, true);

    log.info("Wrote {} country splits to {}: {}", countries.size(), splitRoot, countries);
    return countries;
  }

  /**
   * The records with the split column (uppercased country code, or the unknown directory name),
   * distributed by it for a partitioned write.
   *
   * <p>REBALANCE rather than repartition: grouping by country alone puts all of a country's records
   * (e.g. most of a large dataset for US) in one task, which then shuffles and sorts them alone,
   * slowly and at the mercy of any executor loss. With adaptive execution REBALANCE splits such
   * partitions into tasks of about {@code spark.sql.adaptive.advisoryPartitionSizeInBytes}, still
   * giving few files per country.
   */
  public static Dataset<Row> countrySplitFrame(Dataset<Row> records, String unknownCountryDir) {
    Column countryCode = upper(trim(col("location.countryCode")));
    Column splitKey =
        coalesce(
            when(countryCode.notEqual(lit("")), countryCode), lit(unknownCountryDir.toUpperCase()));
    // the hint needs the column expression: Spark 3.5 doesn't unwrap a Column passed to hint()
    return records.withColumn(SPLIT_COLUMN, splitKey).hint("rebalance", col(SPLIT_COLUMN).expr());
  }
}
