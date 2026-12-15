package org.gbif.pipelines.spark.diag;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.trim;
import static org.apache.spark.sql.functions.upper;
import static org.apache.spark.sql.functions.when;
import static org.gbif.pipelines.spark.Directories.SIMPLE_EVENT;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;
import static org.gbif.pipelines.spark.util.PipelinesConfigUtil.loadConfig;
import static org.gbif.pipelines.spark.util.SparkUtil.getFileSystem;
import static org.gbif.pipelines.spark.util.SparkUtil.getSparkSession;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import lombok.Builder;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.S3Config;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.schema.ParquetSchemas;
import org.gbif.pipelines.spark.util.PipelineArgs;
import org.gbif.pipelines.spark.util.S3Uploader;
import org.gbif.pipelines.spark.util.SimpleRecordLoader;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Migrates {@code simple_occurrence} Parquet written in the legacy layout, where each transform
 * output was a JSON string, to the typed layout of {@link Occurrence} with nested structs.
 *
 * <p>For each dataset, the latest attempt containing {@code simple_occurrence} is migrated (or
 * every attempt with {@code --allAttempts=true}). The result is written to {@code
 * <outputPath>/<datasetKey>/<attempt>/simple_occurrence}, so the {@code <uuid>/<attempt>/} layout
 * is kept. Without {@code --outputPath} the attempt is migrated in place: the new files are written
 * to a temporary directory and swapped in once complete. Attempts already in the typed layout are
 * left untouched in place, or copied when writing to another root.
 *
 * <p>After the migration the records are counted. If an attempt has more than {@code
 * --countrySplitThreshold} records (10 million by default), its records are also written split by
 * {@code location.countryCode}, uppercased, one Parquet directory per country:
 *
 * <pre>
 *   &lt;outputPath&gt;/&lt;datasetKey&gt;/&lt;attempt&gt;/country_splits/occurrence/US
 *   &lt;outputPath&gt;/&lt;datasetKey&gt;/&lt;attempt&gt;/country_splits/occurrence/ES
 *   &lt;outputPath&gt;/&lt;datasetKey&gt;/&lt;attempt&gt;/country_splits/occurrence/UNKNOWN
 * </pre>
 *
 * Records without a country code go to {@code --unknownCountryDir} ({@code UNKNOWN} by default).
 * Every country directory holds the full {@link Occurrence} schema and a schema descriptor.
 *
 * <p>When an S3 bucket is configured ({@code s3Config} in the pipelines config), the result of each
 * attempt is then uploaded to the bucket, keyed by dataset and attempt whatever the output root.
 * Every attempt uploads {@code simple_occurrence}; split attempts also upload the country
 * directories. If the input attempt has a {@code simple_event} directory, it is uploaded as it is
 * (events are not migrated):
 *
 * <pre>
 *   s3://&lt;bucket&gt;/&lt;datasetKey&gt;/&lt;attempt&gt;/Occurrence/...
 *   s3://&lt;bucket&gt;/&lt;datasetKey&gt;/&lt;attempt&gt;/country_splits/Occurrence/US/...
 *   s3://&lt;bucket&gt;/&lt;datasetKey&gt;/&lt;attempt&gt;/Event/...
 * </pre>
 *
 * With {@code failOnError} set in the S3 config, a failed upload fails the attempt; otherwise it is
 * logged and reported in {@link AttemptResult#getS3Error()}. Without a configured bucket nothing is
 * uploaded.
 */
@Slf4j
public class SimpleOccurrenceMigrationPipeline {

  public static final long DEFAULT_COUNTRY_SPLIT_THRESHOLD = 10_000_000L;
  public static final String DEFAULT_UNKNOWN_COUNTRY_DIR = "UNKNOWN";

  /** Country splits, relative to the attempt directory. */
  public static final String COUNTRY_SPLITS = "country_splits/occurrence";

  /** S3 folder of simple_occurrence, as written by the interpretation pipelines. */
  public static final String S3_OCCURRENCE_FOLDER = "Occurrence";

  /** S3 folder of simple_event, as written by the event interpretation pipelines. */
  public static final String S3_EVENT_FOLDER = "Event";

  /** S3 folder of the country splits, relative to {@code <datasetKey>/<attempt>}. */
  public static final String S3_COUNTRY_SPLITS_FOLDER = "country_splits/" + S3_OCCURRENCE_FOLDER;

  static final String MIGRATION_TEMP = "simple_occurrence_migration_temp";
  static final String COUNTRY_SPLITS_TEMP = "country_splits/_occurrence_tmp";
  private static final String SPLIT_COLUMN = "_country_split";
  private static final String SUCCESS_MARKER = "_SUCCESS";

  private static final Pattern UUID_DIR =
      Pattern.compile(
          "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

  /** What happened to the {@code simple_occurrence} of one attempt. */
  public enum Status {
    /** Legacy JSON layout converted to the typed layout. */
    MIGRATED,
    /** Already typed, copied to the output root. */
    COPIED,
    /** Already typed, in place or already present in the output root: nothing written. */
    ALREADY_TYPED,
    FAILED
  }

  @Value
  @Builder
  public static class AttemptResult {
    String datasetKey;
    String attempt;
    Status status;
    long records;
    /** Country directory names written, empty if not split. */
    Set<String> countries;

    String error;

    /**
     * Key prefixes uploaded to in the S3 bucket, in upload order; empty if nothing was uploaded.
     */
    @Builder.Default List<String> s3Prefixes = List.of();

    /** Why an S3 upload failed, if one did and failOnError is off. */
    String s3Error;
  }

  /** Uploads a directory to {@code <targetPrefix>/<relative path>} in the configured bucket. */
  @FunctionalInterface
  public interface DirectoryUploader {
    void upload(Path source, String targetPrefix) throws IOException;
  }

  @Value
  @Builder
  public static class Options {
    String ingestPath;

    /** Root to write to, the ingest path to migrate in place. */
    String outputPath;

    boolean allAttempts;
    boolean overwrite;

    @Builder.Default long countrySplitThreshold = DEFAULT_COUNTRY_SPLIT_THRESHOLD;
    @Builder.Default String unknownCountryDir = DEFAULT_UNKNOWN_COUNTRY_DIR;

    /** Uploads results to S3, null to skip. */
    DirectoryUploader uploader;

    /** Fail the attempt if the S3 upload fails. */
    boolean failOnS3Error;
  }

  @Parameters(separators = "=")
  private static class Args extends PipelineArgs {

    @Parameter(
        names = "--datasetIds",
        description = "Comma separated dataset keys, all datasets under ingestPath if not given")
    private List<String> datasetIds = new ArrayList<>();

    @Parameter(
        names = "--datasetIdsFile",
        description =
            "File with one dataset key per line (blank lines and # comments ignored), "
                + "default filesystem unless a scheme like file:/// is given")
    private String datasetIdsFile;

    @Parameter(
        names = "--ingestPath",
        description = "Root of the dataset/attempt directories, defaults to outputPath in config")
    private String ingestPath;

    @Parameter(
        names = "--outputPath",
        description =
            "Root to write <datasetKey>/<attempt>/ to, defaults to ingestPath (migrate in place)")
    private String outputPath;

    @Parameter(
        names = "--allAttempts",
        description = "Migrate every attempt, not only the latest one per dataset",
        arity = 1)
    private boolean allAttempts = false;

    @Parameter(
        names = "--overwrite",
        description = "Rewrite typed output already present under a different outputPath",
        arity = 1)
    private boolean overwrite = false;

    @Parameter(
        names = "--countrySplitThreshold",
        description = "Write country splits for attempts with more records than this")
    private long countrySplitThreshold = DEFAULT_COUNTRY_SPLIT_THRESHOLD;

    @Parameter(
        names = "--unknownCountryDir",
        description = "Country split directory for records without a country code")
    private String unknownCountryDir = DEFAULT_UNKNOWN_COUNTRY_DIR;
  }

  public static void main(String[] argsv) throws Exception {

    Args args = new Args();
    JCommander jCommander = new JCommander(args);
    jCommander.setAcceptUnknownOptions(true);
    jCommander.parse(argsv);

    if (args.help) {
      jCommander.usage();
      return;
    }

    PipelinesConfig config = loadConfig(args.config);
    SparkSession spark = null;
    FileSystem fileSystem = null;
    S3Client s3 = null;
    List<AttemptResult> results;

    try {
      /* ############ standard init block ########## */
      spark = getSparkSession(args.master, args.appName, config, (builder, cfg) -> {});
      fileSystem = getFileSystem(spark, config);
      /* ############ standard init block - end ########## */

      String ingestPath = args.ingestPath != null ? args.ingestPath : config.getOutputPath();
      String outputPath = args.outputPath != null ? args.outputPath : ingestPath;

      Collection<String> datasetKeys =
          args.datasetIds.isEmpty() && args.datasetIdsFile == null
              ? listDatasetKeys(spark.sparkContext().hadoopConfiguration(), ingestPath)
              : IdentifierExportPipeline.readDatasetKeys(
                  spark, args.datasetIds, args.datasetIdsFile);

      Options.OptionsBuilder options =
          Options.builder()
              .ingestPath(ingestPath)
              .outputPath(outputPath)
              .allAttempts(args.allAttempts)
              .overwrite(args.overwrite)
              .countrySplitThreshold(args.countrySplitThreshold)
              .unknownCountryDir(args.unknownCountryDir);

      S3Config s3Config = config.getS3Config();
      if (s3Config != null && s3Config.isConfigured()) {
        log.info("Results will be copied to s3://{}", s3Config.getBucket());
        S3Client client = S3Uploader.createClient(s3Config);
        s3 = client;
        Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
        options
            .uploader(
                (source, prefix) ->
                    S3Uploader.copyDirectory(
                        client,
                        s3Config.getBucket(),
                        source.getFileSystem(hadoopConf),
                        source,
                        prefix))
            .failOnS3Error(s3Config.isFailOnError());
      } else {
        log.info("No S3 bucket configured, results will not be copied to S3");
      }

      results = run(spark, datasetKeys, options.build());
    } finally {
      if (s3 != null) {
        s3.close();
      }
      if (fileSystem != null) {
        fileSystem.close();
      }
      if (spark != null) {
        spark.stop();
        spark.close();
      }
    }

    long failed = results.stream().filter(r -> r.getStatus() == Status.FAILED).count();
    if (failed > 0) {
      log.error("{} of {} attempts failed to migrate", failed, results.size());
      System.exit(1);
    }
    System.exit(0);
  }

  /**
   * Migrates the attempts of the given datasets. A failing attempt is logged and reported, the
   * others are still migrated.
   */
  public static List<AttemptResult> run(
      SparkSession spark, Collection<String> datasetKeys, Options options) throws IOException {

    long start = System.currentTimeMillis();
    String ingestPath = options.getIngestPath();
    String outputPath = options.getOutputPath();
    Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
    FileSystem inFs = new Path(ingestPath).getFileSystem(hadoopConf);

    List<AttemptResult> results = new ArrayList<>();
    for (String datasetKey : datasetKeys) {
      List<String> attempts =
          findAttempts(inFs, new Path(ingestPath, datasetKey), options.isAllAttempts());
      if (attempts.isEmpty()) {
        log.warn("Skipping {}, no attempt with {}", datasetKey, SIMPLE_OCCURRENCE);
      }
      for (String attempt : attempts) {
        Path inAttempt = new Path(new Path(ingestPath, datasetKey), attempt);
        Path outAttempt = new Path(new Path(outputPath, datasetKey), attempt);
        AttemptResult result;
        try {
          result = migrateAttempt(spark, datasetKey, attempt, inAttempt, outAttempt, options);
        } catch (Exception e) {
          log.error("Failed to migrate {}", inAttempt, e);
          result =
              AttemptResult.builder()
                  .datasetKey(datasetKey)
                  .attempt(attempt)
                  .status(Status.FAILED)
                  .countries(Set.of())
                  .error(e.getMessage())
                  .build();
        }
        log.info(
            "{}/{}: {}, {} records, {} country splits, S3: {}",
            datasetKey,
            attempt,
            result.getStatus(),
            result.getRecords(),
            result.getCountries().size(),
            result.getS3Error() != null ? "failed" : result.getS3Prefixes());
        results.add(result);
      }
    }

    log.info(
        "Processed {} attempts of {} datasets in {} secs: {}",
        results.size(),
        datasetKeys.size(),
        (System.currentTimeMillis() - start) / 1000,
        summarise(results));
    return results;
  }

  static AttemptResult migrateAttempt(
      SparkSession spark,
      String datasetKey,
      String attempt,
      Path inAttempt,
      Path outAttempt,
      Options options)
      throws IOException {

    long countrySplitThreshold = options.getCountrySplitThreshold();
    Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
    FileSystem inFs = inAttempt.getFileSystem(hadoopConf);
    FileSystem outFs = outAttempt.getFileSystem(hadoopConf);

    Path input = new Path(inAttempt, SIMPLE_OCCURRENCE);
    Path output = new Path(outAttempt, SIMPLE_OCCURRENCE);
    boolean inPlace = inFs.makeQualified(input).equals(outFs.makeQualified(output));

    Dataset<Row> df = spark.read().parquet(input.toString());
    boolean legacy = SimpleRecordLoader.isLegacyJson(df.schema());

    Status status;
    if (!legacy && inPlace) {
      log.info("{} is already typed, nothing to migrate", input);
      status = Status.ALREADY_TYPED;
    } else if (!options.isOverwrite() && !inPlace && isTypedOutput(spark, outFs, output)) {
      log.info("{} already holds typed output, use --overwrite=true to rewrite it", output);
      status = Status.ALREADY_TYPED;
    } else {
      Dataset<Occurrence> occurrences = SimpleRecordLoader.toOccurrences(df, input.toString());
      if (inPlace) {
        // can't overwrite the files being read: write next to them, then swap
        Path temp = new Path(outAttempt, MIGRATION_TEMP);
        writeOccurrences(spark, occurrences, temp);
        if (!outFs.delete(output, true)) {
          throw new IOException("Could not delete " + output);
        }
        if (!outFs.rename(temp, output)) {
          throw new IOException("Could not move " + temp + " to " + output);
        }
      } else {
        writeOccurrences(spark, occurrences, output);
      }
      status = legacy ? Status.MIGRATED : Status.COPIED;
    }

    // Parquet count is answered from the footers
    long records = spark.read().parquet(output.toString()).count();

    Set<String> countries = Set.of();
    if (records > countrySplitThreshold) {
      log.info(
          "{} has {} records, over {}, writing country splits",
          output,
          records,
          countrySplitThreshold);
      try {
        countries = writeCountrySplits(spark, outAttempt, options.getUnknownCountryDir());
      } catch (Exception e) {
        // simple_occurrence is already written: report that, a re-run only redoes the split
        throw new IOException(
            "simple_occurrence written ("
                + status
                + ", "
                + records
                + " records) but the country split failed: "
                + e.getMessage(),
            e);
      }
    }

    AttemptResult.AttemptResultBuilder result =
        AttemptResult.builder()
            .datasetKey(datasetKey)
            .attempt(attempt)
            .status(status)
            .records(records)
            .countries(countries);

    if (options.getUploader() != null) {
      // every attempt uploads simple_occurrence, split attempts also upload the country
      // directories, and simple_event is uploaded unmigrated from the input attempt if present
      Map<String, Path> uploads = new LinkedHashMap<>();
      uploads.put(String.join("/", datasetKey, attempt, S3_OCCURRENCE_FOLDER), output);
      if (!countries.isEmpty()) {
        uploads.put(
            String.join("/", datasetKey, attempt, S3_COUNTRY_SPLITS_FOLDER),
            new Path(outAttempt, COUNTRY_SPLITS));
      }
      Path events = new Path(inAttempt, SIMPLE_EVENT);
      if (inFs.exists(events)) {
        uploads.put(String.join("/", datasetKey, attempt, S3_EVENT_FOLDER), events);
      }

      List<String> uploaded = new ArrayList<>();
      List<String> errors = new ArrayList<>();
      for (Map.Entry<String, Path> upload : uploads.entrySet()) {
        String prefix = upload.getKey();
        Path source = upload.getValue();
        try {
          options.getUploader().upload(source, prefix);
          uploaded.add(prefix);
        } catch (Exception e) {
          if (options.isFailOnS3Error()) {
            throw new IOException("Failed to copy " + source + " to S3 " + prefix, e);
          }
          log.error("Failed to copy {} to S3 {}", source, prefix, e);
          errors.add(prefix + ": " + e.getMessage());
        }
      }
      result.s3Prefixes(List.copyOf(uploaded));
      if (!errors.isEmpty()) {
        result.s3Error(String.join("; ", errors));
      }
    }

    return result.build();
  }

  /**
   * Writes the {@code simple_occurrence} of the attempt split by uppercased {@code
   * location.countryCode}, one Parquet directory per country under {@value #COUNTRY_SPLITS}.
   * Replaces earlier splits of the attempt.
   *
   * @return the country directory names written
   */
  static Set<String> writeCountrySplits(
      SparkSession spark, Path outAttempt, String unknownCountryDir) throws IOException {

    FileSystem fs = outAttempt.getFileSystem(spark.sparkContext().hadoopConfiguration());
    Path splitRoot = new Path(outAttempt, COUNTRY_SPLITS);
    Path temp = new Path(outAttempt, COUNTRY_SPLITS_TEMP);

    // one pass: Spark writes <temp>/_country_split=XX/, and leaves the split column out of the
    // files, so each directory has exactly the Occurrence schema
    countrySplitFrame(
            spark.read().parquet(new Path(outAttempt, SIMPLE_OCCURRENCE).toString()),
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
  static Dataset<Row> countrySplitFrame(Dataset<Row> records, String unknownCountryDir) {
    Column countryCode = upper(trim(col("location.countryCode")));
    Column splitKey =
        coalesce(
            when(countryCode.notEqual(lit("")), countryCode), lit(unknownCountryDir.toUpperCase()));
    // the hint needs the column expression: Spark 3.5 doesn't unwrap a Column passed to hint()
    return records.withColumn(SPLIT_COLUMN, splitKey).hint("rebalance", col(SPLIT_COLUMN).expr());
  }

  private static void writeOccurrences(
      SparkSession spark, Dataset<Occurrence> occurrences, Path target) {
    occurrences.write().mode(SaveMode.Overwrite).parquet(target.toString());
    ParquetSchemas.writeDescriptor(
        spark, target.toString(), ParquetSchemas.Published.OCCURRENCE_SCHEMA);
  }

  /** True if the directory holds a complete Parquet output in the typed layout. */
  private static boolean isTypedOutput(SparkSession spark, FileSystem fs, Path dir)
      throws IOException {
    if (!fs.exists(new Path(dir, SUCCESS_MARKER))) {
      return false;
    }
    return !SimpleRecordLoader.isLegacyJson(spark.read().parquet(dir.toString()).schema());
  }

  /**
   * Numeric attempt directories of the dataset that contain {@code simple_occurrence}, oldest
   * first; only the latest unless {@code all}.
   */
  static List<String> findAttempts(FileSystem fs, Path datasetDir, boolean all) throws IOException {
    if (!fs.exists(datasetDir)) {
      return List.of();
    }
    List<String> attempts = new ArrayList<>();
    for (FileStatus s : fs.listStatus(datasetDir)) {
      String name = s.getPath().getName();
      if (s.isDirectory()
          && name.matches("\\d+")
          && fs.exists(new Path(s.getPath(), SIMPLE_OCCURRENCE))) {
        attempts.add(name);
      }
    }
    attempts.sort(Comparator.comparingLong(Long::parseLong));
    if (!all && attempts.size() > 1) {
      return List.of(attempts.get(attempts.size() - 1));
    }
    return attempts;
  }

  /** Dataset keys of the UUID-named directories under the root. */
  static List<String> listDatasetKeys(Configuration hadoopConf, String root) throws IOException {
    Path rootPath = new Path(root);
    FileSystem fs = rootPath.getFileSystem(hadoopConf);
    List<String> keys =
        Arrays.stream(fs.listStatus(rootPath))
            .filter(FileStatus::isDirectory)
            .map(s -> s.getPath().getName())
            .filter(n -> UUID_DIR.matcher(n).matches())
            .sorted()
            .toList();
    log.info("Found {} dataset directories under {}", keys.size(), root);
    return keys;
  }

  /** Counts per status, for logging. */
  static Map<Status, Long> summarise(List<AttemptResult> results) {
    Map<Status, Long> counts = new LinkedHashMap<>();
    for (Status s : Status.values()) {
      counts.put(s, results.stream().filter(r -> r.getStatus() == s).count());
    }
    return counts;
  }
}
