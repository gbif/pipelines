package org.gbif.pipelines.spark.diag;

import static org.gbif.pipelines.spark.Directories.EVENT_PARQUET_EXPORT;
import static org.gbif.pipelines.spark.Directories.PARQUET_EXPORT;
import static org.gbif.pipelines.spark.Directories.SIMPLE_EVENT;
import static org.gbif.pipelines.spark.Directories.SIMPLE_EVENT_WITH_DERIVED;
import static org.gbif.pipelines.spark.Directories.SIMPLE_EVENT_WITH_INHERITED;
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
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.regex.Pattern;
import lombok.Builder;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.S3Config;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.spark.OccurrenceInterpretationPipeline;
import org.gbif.pipelines.spark.export.ParquetExport;
import org.gbif.pipelines.spark.pojo.Event;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.schema.ParquetSchemas;
import org.gbif.pipelines.spark.util.PipelineArgs;
import org.gbif.pipelines.spark.util.S3Uploader;
import org.gbif.pipelines.spark.util.SimpleRecordLoader;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Builds the Parquet exports ({@code parquet_export}, {@code event_parquet_export}, see {@link
 * ParquetExport}) of dataset attempts already interpreted, including attempts written in the legacy
 * layout where each transform output was a JSON string.
 *
 * <p>For each dataset, the latest attempt containing {@code simple_occurrence} or a simple event
 * directory is processed (or every attempt with {@code --allAttempts=true}):
 *
 * <ol>
 *   <li>{@code simple_occurrence}, and the latest of {@code simple_event_with_derived}, {@code
 *       simple_event_with_inherited} and {@code simple_event}, are migrated to the typed layout of
 *       {@link Occurrence} and {@link Event} with nested structs, if they are legacy JSON. The
 *       result is written to {@code <outputPath>/<datasetKey>/<attempt>/<directory>}, so the {@code
 *       <uuid>/<attempt>/} layout is kept. Without {@code --outputPath} the attempt is migrated in
 *       place: the new files are written to a temporary directory and swapped in once complete.
 *       Directories already typed are left untouched in place, or copied when writing to another
 *       root.
 *   <li>The exports are written from the typed records, next to them: {@code
 *       <outputPath>/<datasetKey>/<attempt>/parquet_export} and {@code event_parquet_export}.
 *   <li>When an S3 bucket is configured ({@code s3Config} in the pipelines config), the exports are
 *       uploaded: the contents of {@code parquet_export} to {@code
 *       s3://<bucket>/<datasetKey>/<attempt>/...} (e.g. {@code .../<attempt>/occurrence/}), and
 *       {@code event_parquet_export} to {@code .../<attempt>/event_parquet_export/...}. With {@code
 *       failOnError} set in the S3 config, a failed upload fails the attempt; otherwise it is
 *       logged and reported in {@link AttemptResult#getS3Error()}.
 * </ol>
 *
 * <p>The exports take the dataset's metadata (title, publisher, licence, ...) from the registry, as
 * the interpretation does, unless the config bypasses the registry.
 */
@Slf4j
public class SimpleOccurrenceMigrationPipeline {

  /** The simple event directories, most complete first: the first present is exported. */
  public static final List<String> EVENT_DIRECTORIES =
      List.of(SIMPLE_EVENT_WITH_DERIVED, SIMPLE_EVENT_WITH_INHERITED, SIMPLE_EVENT);

  static final String MIGRATION_TEMP_SUFFIX = "_migration_temp";
  private static final String SUCCESS_MARKER = "_SUCCESS";

  private static final Pattern UUID_DIR =
      Pattern.compile(
          "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

  /** What happened to the simple records of one attempt. */
  public enum Status {
    /** Legacy JSON layout converted to the typed layout. */
    MIGRATED,
    /** Already typed, copied to the output root. */
    COPIED,
    /** Already typed, in place or already present in the output root: nothing written. */
    ALREADY_TYPED,
    /** Not in the attempt. */
    ABSENT,
    FAILED
  }

  @Value
  @Builder
  public static class AttemptResult {
    String datasetKey;
    String attempt;

    /** What happened to simple_occurrence. */
    Status status;

    /** What happened to the simple event directory. */
    Status eventStatus;

    /** Occurrences exported, 0 if none. */
    long records;

    /** Events exported, 0 if none. */
    long events;

    /** Export directories written, e.g. parquet_export. */
    @Builder.Default List<String> exports = List.of();

    String error;

    /**
     * Key prefixes uploaded to in the S3 bucket, in upload order; empty if nothing was uploaded.
     */
    @Builder.Default List<String> s3Prefixes = List.of();

    /** Why an S3 upload failed, if one did and failOnError is off. */
    String s3Error;
  }

  /**
   * Uploads a directory to {@code <targetPrefix>/<relative path>} in the configured bucket,
   * replacing what is under {@code <targetPrefix>/} except the folders {@code keep}.
   */
  @FunctionalInterface
  public interface DirectoryUploader {
    void upload(Path source, String targetPrefix, Set<String> keep) throws IOException;
  }

  /** A directory to upload, and the folders under its target to leave in place. */
  private record Upload(Path source, Set<String> keep) {}

  @Value
  @Builder
  public static class Options {
    String ingestPath;

    /** Root to write to, the ingest path to migrate in place. */
    String outputPath;

    boolean allAttempts;
    boolean overwrite;

    /** The pipelines config: classifications and export settings. */
    PipelinesConfig config;

    /** The dataset metadata of an attempt, (datasetKey, attempt) -> metadata. */
    BiFunction<String, Integer, MetadataRecord> metadata;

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
              .config(config)
              .metadata(
                  (datasetKey, attempt) ->
                      OccurrenceInterpretationPipeline.getMetadataRecord(
                          config, datasetKey, attempt));

      S3Config s3Config = config.getS3Config();
      if (s3Config != null && s3Config.isConfigured()) {
        log.info("Exports will be copied to s3://{}", s3Config.getBucket());
        S3Client client = S3Uploader.createClient(s3Config);
        s3 = client;
        Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
        options
            .uploader(
                (source, prefix, keep) ->
                    S3Uploader.copyDirectory(
                        client,
                        s3Config.getBucket(),
                        source.getFileSystem(hadoopConf),
                        source,
                        prefix,
                        keep))
            .failOnS3Error(s3Config.isFailOnError());
      } else {
        log.info("No S3 bucket configured, exports will not be copied to S3");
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
      log.error("{} of {} attempts failed", failed, results.size());
      System.exit(1);
    }
    System.exit(0);
  }

  /**
   * Migrates and exports the attempts of the given datasets. A failing attempt is logged and
   * reported, the others are still processed.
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
        log.warn("Skipping {}, no attempt with simple occurrences or events", datasetKey);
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
                  .error(e.getMessage())
                  .build();
        }
        log.info(
            "{}/{}: occurrences {} ({}), events {} ({}), exports {}, S3: {}",
            datasetKey,
            attempt,
            result.getStatus(),
            result.getRecords(),
            result.getEventStatus(),
            result.getEvents(),
            result.getExports(),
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

    Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
    FileSystem inFs = inAttempt.getFileSystem(hadoopConf);
    PipelinesConfig config =
        options.getConfig() != null ? options.getConfig() : new PipelinesConfig();
    MetadataRecord metadata = metadata(options, datasetKey, attempt);

    AttemptResult.AttemptResultBuilder result =
        AttemptResult.builder().datasetKey(datasetKey).attempt(attempt);
    List<String> exports = new ArrayList<>();
    Map<String, Upload> uploads = new LinkedHashMap<>();

    // occurrences
    Status occurrenceStatus = Status.ABSENT;
    if (inFs.exists(new Path(inAttempt, SIMPLE_OCCURRENCE))) {
      occurrenceStatus =
          migrateDirectory(
              spark,
              inAttempt,
              outAttempt,
              SIMPLE_OCCURRENCE,
              options,
              path -> SimpleRecordLoader.loadOccurrences(spark, path).toDF(),
              ParquetSchemas.Published.OCCURRENCE_SCHEMA);
      Dataset<Occurrence> occurrences =
          SimpleRecordLoader.loadOccurrences(
              spark, new Path(outAttempt, SIMPLE_OCCURRENCE).toString());
      long records =
          ParquetExport.writeOccurrenceExport(
                  spark, config, occurrences, metadata, outAttempt.toString())
              .get(ParquetExport.OCCURRENCE);
      result.records(records);
      exports.add(PARQUET_EXPORT);
      uploads.put(
          S3Uploader.occurrencePrefix(datasetKey, attempt),
          new Upload(new Path(outAttempt, PARQUET_EXPORT), S3Uploader.OCCURRENCE_KEEP));
    }
    result.status(occurrenceStatus);

    // events
    Status eventStatus = Status.ABSENT;
    String eventDirectory = eventDirectory(inFs, inAttempt);
    if (eventDirectory != null) {
      eventStatus =
          migrateDirectory(
              spark,
              inAttempt,
              outAttempt,
              eventDirectory,
              options,
              path -> SimpleRecordLoader.loadEvents(spark, path).toDF(),
              ParquetSchemas.Published.EVENT_SCHEMA);
      Dataset<Event> events =
          SimpleRecordLoader.loadEvents(spark, new Path(outAttempt, eventDirectory).toString());
      long eventCount =
          ParquetExport.writeEventExport(spark, config, events, metadata, outAttempt.toString())
              .get(ParquetExport.EVENT);
      result.events(eventCount);
      exports.add(EVENT_PARQUET_EXPORT);
      uploads.put(
          S3Uploader.eventPrefix(datasetKey, attempt),
          new Upload(new Path(outAttempt, EVENT_PARQUET_EXPORT), Set.of()));
    }
    result.eventStatus(eventStatus);
    result.exports(List.copyOf(exports));

    if (options.getUploader() != null && !uploads.isEmpty()) {
      List<String> uploaded = new ArrayList<>();
      List<String> errors = new ArrayList<>();
      for (Map.Entry<String, Upload> upload : uploads.entrySet()) {
        String prefix = upload.getKey();
        Path source = upload.getValue().source();
        try {
          options.getUploader().upload(source, prefix, upload.getValue().keep());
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

  private static MetadataRecord metadata(Options options, String datasetKey, String attempt) {
    if (options.getMetadata() == null) {
      return MetadataRecord.newBuilder().setDatasetKey(datasetKey).build();
    }
    return options.getMetadata().apply(datasetKey, Integer.parseInt(attempt));
  }

  /**
   * Migrates one simple record directory of an attempt to the typed layout, to the same directory
   * of the output attempt.
   */
  static Status migrateDirectory(
      SparkSession spark,
      Path inAttempt,
      Path outAttempt,
      String directory,
      Options options,
      Function<String, Dataset<Row>> toTyped,
      ParquetSchemas.Published schema)
      throws IOException {

    Configuration hadoopConf = spark.sparkContext().hadoopConfiguration();
    FileSystem inFs = inAttempt.getFileSystem(hadoopConf);
    FileSystem outFs = outAttempt.getFileSystem(hadoopConf);

    Path input = new Path(inAttempt, directory);
    Path output = new Path(outAttempt, directory);
    boolean inPlace = inFs.makeQualified(input).equals(outFs.makeQualified(output));

    Dataset<Row> df = spark.read().parquet(input.toString());
    boolean legacy = SimpleRecordLoader.isLegacyJson(df.schema());

    if (!legacy && inPlace) {
      log.info("{} is already typed, nothing to migrate", input);
      return Status.ALREADY_TYPED;
    }
    if (!options.isOverwrite() && !inPlace && isTypedOutput(spark, outFs, output)) {
      log.info("{} already holds typed output, use --overwrite=true to rewrite it", output);
      return Status.ALREADY_TYPED;
    }

    Dataset<Row> typed = toTyped.apply(input.toString());
    if (inPlace) {
      // can't overwrite the files being read: write next to them, then swap
      Path temp = new Path(outAttempt, directory + MIGRATION_TEMP_SUFFIX);
      writeTyped(spark, typed, temp, schema);
      if (!outFs.delete(output, true)) {
        throw new IOException("Could not delete " + output);
      }
      if (!outFs.rename(temp, output)) {
        throw new IOException("Could not move " + temp + " to " + output);
      }
    } else {
      writeTyped(spark, typed, output, schema);
    }
    return legacy ? Status.MIGRATED : Status.COPIED;
  }

  private static void writeTyped(
      SparkSession spark, Dataset<Row> records, Path target, ParquetSchemas.Published schema) {
    records.write().mode(SaveMode.Overwrite).parquet(target.toString());
    ParquetSchemas.writeDescriptor(spark, target.toString(), schema);
  }

  /** True if the directory holds a complete Parquet output in the typed layout. */
  private static boolean isTypedOutput(SparkSession spark, FileSystem fs, Path dir)
      throws IOException {
    if (!fs.exists(new Path(dir, SUCCESS_MARKER))) {
      return false;
    }
    return !SimpleRecordLoader.isLegacyJson(spark.read().parquet(dir.toString()).schema());
  }

  /** The most complete simple event directory of the attempt, null if it has none. */
  static String eventDirectory(FileSystem fs, Path attempt) throws IOException {
    for (String dir : EVENT_DIRECTORIES) {
      if (fs.exists(new Path(attempt, dir))) {
        return dir;
      }
    }
    return null;
  }

  /**
   * Numeric attempt directories of the dataset that contain simple occurrences or events, oldest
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
          && (fs.exists(new Path(s.getPath(), SIMPLE_OCCURRENCE))
              || eventDirectory(fs, s.getPath()) != null)) {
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

  /** Counts per occurrence status, for logging. */
  static Map<Status, Long> summarise(List<AttemptResult> results) {
    Map<Status, Long> counts = new LinkedHashMap<>();
    for (Status s : Status.values()) {
      counts.put(s, results.stream().filter(r -> r.getStatus() == s).count());
    }
    return counts;
  }
}
