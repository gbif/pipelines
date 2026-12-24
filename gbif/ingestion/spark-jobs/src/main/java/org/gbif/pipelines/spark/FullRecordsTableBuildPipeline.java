package org.gbif.pipelines.spark;

import static org.gbif.pipelines.spark.ArgsConstants.*;
import static org.gbif.pipelines.spark.util.FullBuildUtils.checkDatasetTypeSupported;
import static org.gbif.pipelines.spark.util.LogUtil.timeAndRecPerSecond;
import static org.gbif.pipelines.spark.util.PipelinesConfigUtil.loadConfig;
import static org.gbif.pipelines.spark.util.SparkUtil.getFileSystem;
import static org.gbif.pipelines.spark.util.SparkUtil.getSparkSession;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.gbif.api.vocabulary.DatasetType;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.RecordsTableConfig;
import org.gbif.pipelines.spark.records.RecordsTableWriter;
import org.gbif.pipelines.spark.records.RecordsTableWriter.RecordType;
import org.gbif.pipelines.spark.records.RecordsTableWriter.RecordsLoad;
import org.gbif.pipelines.spark.util.FullBuildUtils;
import org.gbif.pipelines.spark.util.MixedSchemaReader;
import org.gbif.pipelines.spark.util.PipelineArgs;

/**
 * Rebuilds the HBase records table of occurrences or events (see docs/hbase-records-tables.md) from
 * the last successful interpretation of every dataset, without touching Elasticsearch. It reads the
 * same parquet as {@link FullIndexBuildPipeline} and loads the datasets in batches of about {@code
 * --batchRecords} records, writing a new manifest for each. Each batch is written, bulk loaded and
 * committed before the next one starts, which bounds the shuffle, the spills and the HFiles staged
 * at once. After a failure, {@code --startBatch} resumes from the batch that failed: the batches
 * are the same as long as the source parquet is.
 *
 * <p>With {@code --truncate=true} the table is emptied, keeping its regions, and its manifests
 * removed before the load. Without it, the records are replaced but the records no longer in the
 * datasets loaded aren't deleted, as the live index may still return their keys: the manifests of
 * the load are left pending, and the next incremental load of each dataset deletes them once its
 * index is live. {@code --deleteRemoved=true} deletes them straight away, for when the index no
 * longer returns them, e.g. after the index has been rebuilt from the same parquet.
 *
 * <p>With {@code --createTable=true} the table is created, pre-split into {@code --regions} regions
 * (the configured occurrenceRegions or eventRegions by default), and its manifests removed, the job
 * then is the only one using it. The table must not exist.
 *
 * <p>The compactions of the table are disabled while the batches load, so each batch's HFiles
 * aren't rewritten while the next one is written. Once the last batch is loaded they are enabled
 * and a major compaction requested. A failed build leaves them disabled until a resumed one
 * completes.
 *
 * <p>{@code --table} and {@code --manifestPath} build a new, pre-split table next to the live one,
 * to point the configuration at once built.
 *
 * <p>{@code --datasetKeys} loads only the given datasets, from their last successful
 * interpretation, into the existing table. The compactions of the table aren't changed then.
 */
@Slf4j
public class FullRecordsTableBuildPipeline {

  @Parameters(separators = "=")
  private static class Args extends PipelineArgs {

    @Parameter(names = NUMBER_OF_SHARDS_ARG, description = "Number of shards")
    private int numberOfShards = 2400;

    @Parameter(
        names = SOURCE_DIRECTORY_ARG,
        description =
            "Directory containing the parquet to load, json for occurrences and event_json for events by default")
    private String sourceDirectory = null;

    @Parameter(
        names = "--datasetKeys",
        description =
            "Comma separated keys of the datasets to load, all the datasets by default. "
                + "Can't be used with --truncate or --createTable.")
    private List<String> datasetKeys = new ArrayList<>();

    @Parameter(names = DATASET_TYPE_ARG, description = "OCCURRENCE or SAMPLING_EVENT")
    private DatasetType datasetType = DatasetType.OCCURRENCE;

    @Parameter(
        names = UNSUCCESSFUL_DUMP_FILENAME,
        description =
            "Filename to dump the list of unsuccessful datasets to in HDFS for later review")
    private String unsuccessfulDumpFilename = "unsuccessful-records-table-datasets.txt";

    @Parameter(
        names = "--earliestModificationTime",
        description =
            "Only consider parquet files modified after this time (ISO 8601 format, e.g. 2024-01-01T00:00:00Z)")
    private String earliestModificationTime = null;

    @Parameter(
        names = "--truncate",
        description =
            "Empty the table, keeping its regions, and remove its manifests before loading. "
                + "The API serves no records from the table until the load completes.",
        arity = 1)
    private boolean truncate = false;

    @Parameter(
        names = "--deleteRemoved",
        description =
            "Delete the records no longer in the datasets loaded. Only when the index no longer "
                + "returns them, otherwise the next incremental load of each dataset deletes them.",
        arity = 1)
    private boolean deleteRemoved = false;

    @Parameter(
        names = "--batchRecords",
        description =
            "Approximate number of records per batch, a dataset with more records is a batch of its own")
    private long batchRecords = 100_000_000L;

    @Parameter(
        names = "--startBatch",
        description = "First batch to load, starting from 0, to resume a build that failed")
    private int startBatch = 0;

    @Parameter(
        names = "--createTable",
        description =
            "Create the table, pre-split and empty, and remove its manifests. The table must not exist.",
        arity = 1)
    private boolean createTable = false;

    @Parameter(
        names = "--regions",
        description =
            "Regions of the created table instead of the configured occurrenceRegions or eventRegions "
                + "(100 and 16 by default), at most 100 for occurrences, one per salt")
    private Integer regions = null;

    @Parameter(
        names = "--table",
        description =
            "HBase table to build instead of the configured one, e.g. a new pre-split table")
    private String table = null;

    @Parameter(
        names = "--manifestPath",
        description =
            "Manifest directory to use instead of the configured one, required with --table, "
                + "as the manifests describe the keys of one table")
    private String manifestPath = null;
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

    checkDatasetTypeSupported(args.datasetType);

    PipelinesConfig config = loadConfig(args.config);
    RecordType type =
        args.datasetType == DatasetType.OCCURRENCE ? RecordType.OCCURRENCE : RecordType.EVENT;
    overrideTable(config.getRecordsTableConfig(), type, args.table, args.manifestPath);

    /* ############ standard init block ########## */
    SparkSession spark =
        getSparkSession(
            args.master, "Rebuild records table - " + args.datasetType, config, (builder, c) -> {});
    FileSystem fileSystem = getFileSystem(spark, config);
    /* ############ standard init block - end ########## */

    run(spark, fileSystem, config, RecordsTableWriter.hbaseConfiguration(config), type, args);

    fileSystem.close();
    spark.stop();
    spark.close();
  }

  private static void run(
      SparkSession spark,
      FileSystem fileSystem,
      PipelinesConfig config,
      Configuration hbaseConf,
      RecordType type,
      Args args)
      throws IOException {

    long start = System.currentTimeMillis();

    Set<String> datasetKeys = datasetKeys(args.datasetKeys);
    boolean allDatasets = datasetKeys.isEmpty();
    if (!allDatasets && (args.truncate || args.createTable)) {
      throw new IllegalArgumentException(
          "--truncate and --createTable would remove the datasets not in --datasetKeys, "
              + "load them without it");
    }

    FullBuildUtils.DirectoryScanResult scanResult =
        FullBuildUtils.getSuccessfulParquetFilePaths(
            fileSystem,
            config,
            sourceDirectory(args.sourceDirectory, type),
            config.getRebuildPath() + "/" + args.unsuccessfulDumpFilename,
            args.earliestModificationTime);
    if (!allDatasets) {
      scanResult = selectDatasets(scanResult, datasetKeys);
    }

    if (scanResult.successfulPaths().isEmpty()) {
      log.warn("No datasets with successful interpretations found. Exiting.");
      return;
    }

    log.info(
        "Building {} records table {} from {} datasets",
        type,
        type.table(config.getRecordsTableConfig()),
        scanResult.datasetAttemptMap().size());

    if ((args.truncate || args.createTable) && args.startBatch > 0) {
      throw new IllegalArgumentException(
          "--truncate and --createTable would remove the batches before --startBatch, resume without them");
    }
    if (args.truncate && args.createTable) {
      throw new IllegalArgumentException(
          "--createTable creates an empty table, don't --truncate it");
    }
    if (args.createTable) {
      RecordsTableConfig tableConfig = config.getRecordsTableConfig();
      int regions =
          args.regions != null
              ? args.regions
              : type == RecordType.OCCURRENCE
                  ? tableConfig.getOccurrenceRegions()
                  : tableConfig.getEventRegions();
      RecordsTableWriter.createTable(fileSystem, config, hbaseConf, type, regions);
    } else if (args.truncate) {
      RecordsTableWriter.truncate(fileSystem, config, hbaseConf, type);
    }
    // a few datasets don't need the compactions of the whole table changed
    if (allDatasets) {
      RecordsTableWriter.compactions(config, hbaseConf, type, false);
    }

    long loaded;
    try {
      loaded = load(spark, fileSystem, config, hbaseConf, type, args, scanResult);
    } catch (IOException | RuntimeException e) {
      // the table keeps serving incremental loads until the build is resumed, without compactions
      // its store files would pile up and block the flushes of the Puts
      if (allDatasets) {
        try {
          RecordsTableWriter.compactions(config, hbaseConf, type, true);
          log.warn("Build failed, compactions of {} enabled again", type);
        } catch (IOException | RuntimeException enableFailure) {
          e.addSuppressed(enableFailure);
        }
      }
      throw e;
    }

    if (allDatasets) {
      RecordsTableWriter.compactions(config, hbaseConf, type, true);
      RecordsTableWriter.majorCompact(config, hbaseConf, type);
    }
    log.info(timeAndRecPerSecond("full-records-table-build", start, loaded));
  }

  /**
   * Loads the batches of the scanned datasets
   *
   * @return the number of records loaded
   */
  private static long load(
      SparkSession spark,
      FileSystem fileSystem,
      PipelinesConfig config,
      Configuration hbaseConf,
      RecordType type,
      Args args,
      FullBuildUtils.DirectoryScanResult scanResult)
      throws IOException {

    // only the dataset key column is read to count, a cheap pass over the parquet. The counts only
    // size the batches, a dataset reinterpreted meanwhile may have replaced the files listed
    Map<String, Long> recordCounts =
        spark
            .read()
            .option("ignoreMissingFiles", "true")
            .parquet(scanResult.successfulPaths().toArray(new String[0]))
            .groupBy(RecordsTableWriter.DOCUMENT_DATASET_KEY)
            .count()
            .collectAsList()
            .stream()
            .collect(Collectors.toMap(r -> r.getString(0), r -> r.getLong(1)));

    List<Map<String, Integer>> batches =
        batches(scanResult.datasetAttemptMap(), recordCounts, args.batchRecords);
    log.info(
        "Loading {} records of {} datasets in {} batches, starting from batch {}",
        recordCounts.values().stream().mapToLong(Long::longValue).sum(),
        scanResult.datasetAttemptMap().size(),
        batches.size(),
        args.startBatch);

    Map<String, String> datasetPaths = datasetPaths(scanResult.successfulPaths());
    long loaded = 0;
    long removed = 0;
    for (int i = args.startBatch; i < batches.size(); i++) {
      Map<String, Integer> batch = batches.get(i);
      long batchStart = System.currentTimeMillis();
      log.info("Loading batch {} of {}, {} datasets", i, batches.size(), batch.size());

      String[] paths =
          batch.keySet().stream()
              .map(datasetPaths::get)
              .filter(Objects::nonNull)
              .toArray(String[]::new);
      Dataset<Row> documents = readDocuments(spark, paths).coalesce(args.numberOfShards);

      RecordsLoad load =
          RecordsTableWriter.load(
              spark,
              fileSystem,
              config,
              hbaseConf,
              type,
              batch,
              documents,
              config.getRebuildPath() + "/records-" + type.name().toLowerCase());

      if (commits(args)) {
        removed += load.commit();
      }
      loaded += load.getLoaded();
      log.info(
          "Batch {} of {}: {}",
          i,
          batches.size(),
          timeAndRecPerSecond("full-records-table-build", batchStart, load.getLoaded()));
    }

    if (commits(args)) {
      log.info("Loaded {} records and removed {}", loaded, removed);
    } else {
      log.info(
          "Loaded {} records, the ones removed from the datasets are deleted by their next incremental load",
          loaded);
    }
    return loaded;
  }

  /** The distinct, trimmed dataset keys, empty for all the datasets */
  static Set<String> datasetKeys(List<String> datasetKeys) {
    return datasetKeys.stream()
        .map(String::trim)
        .filter(k -> !k.isEmpty())
        .collect(Collectors.toCollection(TreeSet::new));
  }

  /**
   * Keeps only the given datasets of a scan. The datasets without a successful interpretation are
   * logged and skipped, their records are left as they are.
   */
  static FullBuildUtils.DirectoryScanResult selectDatasets(
      FullBuildUtils.DirectoryScanResult scanResult, Set<String> datasetKeys) {
    Map<String, Integer> attempts = new TreeMap<>(scanResult.datasetAttemptMap());
    attempts.keySet().retainAll(datasetKeys);

    Set<String> missing = new TreeSet<>(datasetKeys);
    missing.removeAll(attempts.keySet());
    if (!missing.isEmpty()) {
      log.warn("No successful interpretation of datasets {}, not loading them", missing);
    }

    List<String> paths =
        datasetPaths(scanResult.successfulPaths()).entrySet().stream()
            .filter(e -> attempts.containsKey(e.getKey()))
            .map(Map.Entry::getValue)
            .sorted()
            .collect(Collectors.toList());
    return new FullBuildUtils.DirectoryScanResult(paths, attempts);
  }

  /**
   * Reads the documents of the datasets. Their schemas are merged as datasets may have been
   * interpreted with different schema versions (e.g. newly added nested fields), otherwise the
   * fields missing from the file the schema is read from are dropped for all datasets. Fields
   * widened from float to double are read as double, see {@link MixedSchemaReader}.
   */
  static Dataset<Row> readDocuments(SparkSession spark, String... paths) {
    return MixedSchemaReader.read(spark, paths);
  }

  /**
   * Whether the loads are committed, deleting the records no longer in the datasets. Only when the
   * index can't return them: the table was emptied or created, or they were asked to be deleted. An
   * uncommitted load leaves its manifests pending, the next load of the dataset deletes the records
   * they no longer have, see {@link RecordsTableWriter}.
   */
  static boolean commits(boolean truncate, boolean createTable, boolean deleteRemoved) {
    return truncate || createTable || deleteRemoved;
  }

  private static boolean commits(Args args) {
    return commits(args.truncate, args.createTable, args.deleteRemoved);
  }

  /** The given source directory, or the one of the documents of the record type */
  static String sourceDirectory(String sourceDirectory, RecordType type) {
    if (sourceDirectory != null) {
      return sourceDirectory;
    }
    return type == RecordType.OCCURRENCE ? Directories.OCCURRENCE_JSON : Directories.EVENT_JSON;
  }

  /**
   * Groups the datasets, in key order, into batches of up to {@code batchRecords} records. A
   * dataset with more records is a batch of its own. The datasets without records join the batch
   * being built, so their records are removed as part of it.
   *
   * @return the attempt of each dataset of each batch
   */
  static List<Map<String, Integer>> batches(
      Map<String, Integer> datasetAttempts, Map<String, Long> recordCounts, long batchRecords) {
    List<Map<String, Integer>> batches = new ArrayList<>();
    Map<String, Integer> batch = new TreeMap<>();
    long batchCount = 0;
    for (String datasetKey : new TreeSet<>(datasetAttempts.keySet())) {
      long count = recordCounts.getOrDefault(datasetKey, 0L);
      if (count > 0 && batchCount > 0 && batchCount + count > batchRecords) {
        batches.add(batch);
        batch = new TreeMap<>();
        batchCount = 0;
      }
      batch.put(datasetKey, datasetAttempts.get(datasetKey));
      batchCount += count;
    }
    if (!batch.isEmpty()) {
      batches.add(batch);
    }
    return batches;
  }

  /**
   * Source path of each dataset, the paths are {@code
   * <outputPath>/<datasetKey>/<attempt>/<source>/}
   */
  static Map<String, String> datasetPaths(List<String> paths) {
    return paths.stream()
        .collect(Collectors.toMap(p -> new Path(p).getParent().getParent().getName(), p -> p));
  }

  /** Points the record type at another table and its own manifests */
  static void overrideTable(
      RecordsTableConfig config, RecordType type, String table, String manifestPath) {
    if (table != null && manifestPath == null) {
      throw new IllegalArgumentException(
          "--manifestPath is required with --table, the configured manifests are of another table");
    }
    if (table != null) {
      if (type == RecordType.OCCURRENCE) {
        config.setOccurrenceTable(table);
      } else {
        config.setEventTable(table);
      }
    }
    if (manifestPath != null) {
      config.setManifestPath(manifestPath);
    }
  }
}
