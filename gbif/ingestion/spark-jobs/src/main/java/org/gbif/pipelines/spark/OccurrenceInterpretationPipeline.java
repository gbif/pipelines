/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.gbif.pipelines.spark;

import static org.apache.spark.sql.functions.*;
import static org.gbif.pipelines.core.converters.ConverterUtils.cleanVerbatim;
import static org.gbif.pipelines.core.utils.MetricsUtil.writeMetricsYaml;
import static org.gbif.pipelines.spark.ArgsConstants.*;
import static org.gbif.pipelines.spark.Directories.*;
import static org.gbif.pipelines.spark.util.LogUtil.timeAndRecPerSecond;
import static org.gbif.pipelines.spark.util.PipelinesConfigUtil.loadConfig;
import static org.gbif.pipelines.spark.util.SparkUtil.getFileSystem;
import static org.gbif.pipelines.spark.util.SparkUtil.getSparkSession;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.ThreadContext;
import org.apache.spark.api.java.function.FilterFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.sql.*;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.StructType;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.pipelines.common.PipelinesVariables;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.converters.MultimediaConverter;
import org.gbif.pipelines.core.converters.OccurrenceHdfsRecordConverter;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.core.functions.SerializableSupplier;
import org.gbif.pipelines.core.interpreters.metadata.MetadataInterpreter;
import org.gbif.pipelines.core.pojo.HdfsConfigs;
import org.gbif.pipelines.core.utils.FsUtils;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.io.avro.*;
import org.gbif.pipelines.io.avro.grscicoll.GrscicollRecord;
import org.gbif.pipelines.io.avro.json.OccurrenceJsonRecord;
import org.gbif.pipelines.keygen.HBaseLockingKey;
import org.gbif.pipelines.spark.pojo.JsResult;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.pojo.OccurrenceInterpretType;
import org.gbif.pipelines.spark.util.JsRunner;
import org.gbif.pipelines.spark.util.MapperUtil;
import org.gbif.pipelines.spark.util.SingleDatasetPipelineArgs;
import org.gbif.pipelines.transform.*;
import org.gbif.pipelines.transform.factory.KeygenServiceFactory;
import org.graalvm.polyglot.Value;
import scala.Tuple2;

/**
 * Main class for the Spark pipeline that interprets occurrence records.
 *
 * <p>This pipeline reads extended records and identifiers from disk, processes them, and writes the
 * interpreted occurrences to two outputs:
 *
 * <ol>
 *   <li>A Parquet file containing the occurrences in a format suitable for indexing in
 *       Elasticsearch
 *   <li>A Parquet file containing the occurrences in a format suitable for HDFS view
 * </ol>
 */
@Slf4j
public class OccurrenceInterpretationPipeline {

  static final ObjectMapper MAPPER = MapperUtil.MAPPER_NON_EMPTY;

  public static final String METRICS_FILENAME = "verbatim-to-occurrence.yml";

  static final String JS_SCRIPT = "/js/test.js";
  static final String JS_FUNCTION = "describeRecord";

  @Parameters(separators = "=")
  private static class Args extends SingleDatasetPipelineArgs {

    @Parameter(
        names = "--tripletValid",
        description = "DWCA validation from crawler, all triplets are unique",
        required = false,
        arity = 1)
    private boolean tripletValid = false;

    @Parameter(
        names = "--occurrenceIdValid",
        description = "DWCA validation from crawler, all occurrenceIds are unique",
        required = false,
        arity = 1)
    private boolean occurrenceIdValid = true;

    @Parameter(names = NUMBER_OF_SHARDS_ARG, description = "Number of shards")
    private int numberOfShards = 1;

    @Parameter(
        names = "--interpretTypes",
        description = "Use checkpoints where possible",
        arity = 1)
    private List<String> interpretTypes = null;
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
    String datasetId = args.datasetId;
    int attempt = args.attempt;
    SparkSession spark = null;
    FileSystem fileSystem = null;

    try {
      // init spark and filesystem
      spark =
          getSparkSession(
              args.master,
              args.appName,
              config,
              OccurrenceInterpretationPipeline::configSparkSession);
      fileSystem = getFileSystem(spark, config);

      // If a single interpret type was passed, parse it and run the requested sub-run
      Optional<OccurrenceInterpretType> interpretTypeOpt =
          (args.interpretTypes != null && args.interpretTypes.size() == 1)
              ? OccurrenceInterpretType.fromString(args.interpretTypes.get(0))
              : Optional.empty();

      if (interpretTypeOpt.isPresent() && interpretTypeOpt.get() != OccurrenceInterpretType.ALL) {
        OccurrenceInterpretType it = interpretTypeOpt.get();
        switch (it) {
          case MULTI_TAXONOMY:
            log.info("Running only taxonomy interpretation");
            TaxonomyRefreshPipeline.runTaxonomy(
                spark, fileSystem, config, datasetId, attempt, args.numberOfShards);
            break;
          case CLUSTERING:
            log.info("Running only clustering interpretation");
            ClusteringRefreshPipeline.runClustering(
                spark, fileSystem, config, datasetId, attempt, args.numberOfShards);
            break;
          case REGEN_OUTPUTS:
            log.info("Running output regeneration");
            regenOutput(spark, config, datasetId, attempt, args.numberOfShards);
            break;
          case REGEN_JSON_OUTPUTS:
            log.info("Running JSON output regeneration");
            regenJsonOutput(spark, config, datasetId, attempt, args.numberOfShards);
            break;
          case REGEN_HDFS_OUTPUTS:
            log.info("Running HDFS output regeneration");
            regenHdfsOutput(spark, config, datasetId, attempt, args.numberOfShards);
            break;
          case PHYLOGENY:
            log.info("Running only the phylogenetic trees");
            PhylogeneticTreePipeline.run(spark, fileSystem, config, datasetId, attempt);
            break;
          case JS_TEST:
            log.info("Running JavaScript test");
            runJsTest(spark, config, datasetId, attempt);
            break;
          default:
            throw new IllegalArgumentException("Unsupported interpretation type: " + it);
        }
      } else {
        runInterpretation(
            spark,
            fileSystem,
            config,
            datasetId,
            attempt,
            args.numberOfShards,
            args.tripletValid,
            args.occurrenceIdValid,
            args.interpretTypes);
      }
    } finally {
      if (fileSystem != null) {
        fileSystem.close();
      }
      if (spark != null) {
        spark.stop();
        spark.close();
      }
    }

    if (args.useSystemExit) {
      System.exit(0);
    }
  }

  public static void configSparkSession(
      SparkSession.Builder sparkBuilder, PipelinesConfig config) {}

  public static void regenOutput(
      SparkSession spark,
      PipelinesConfig config,
      String datasetId,
      int attempt,
      int numberOfShards) {

    String outputPath = String.format("%s/%s/%d", config.getOutputPath(), datasetId, attempt);
    final MetadataRecord metadata = getMetadataRecord(config, datasetId, attempt);

    Dataset<Occurrence> interpreted = loadSimpleInterpreted(spark, outputPath);
    generateOutputs(spark, config, numberOfShards, interpreted, metadata, outputPath);
  }

  public static void regenJsonOutput(
      SparkSession spark,
      PipelinesConfig config,
      String datasetId,
      int attempt,
      int numberOfShards) {

    String outputPath = String.format("%s/%s/%d", config.getOutputPath(), datasetId, attempt);
    final MetadataRecord metadata = getMetadataRecord(config, datasetId, attempt);

    Dataset<Occurrence> interpreted = loadSimpleInterpreted(spark, outputPath);

    sparkLog(spark, "toJson", "Writing JSON output");
    toJson(interpreted, metadata, numberOfShards)
        .write()
        .mode(SaveMode.Overwrite)
        .parquet(outputPath + "/" + OCCURRENCE_JSON);
  }

  public static void regenHdfsOutput(
      SparkSession spark,
      PipelinesConfig config,
      String datasetId,
      int attempt,
      int numberOfShards) {

    String outputPath = String.format("%s/%s/%d", config.getOutputPath(), datasetId, attempt);
    final MetadataRecord metadata = getMetadataRecord(config, datasetId, attempt);

    Dataset<Occurrence> interpreted = loadSimpleInterpreted(spark, outputPath);

    // write parquet for hdfs view
    sparkLog(spark, "toHdfs", "Writing HDFS output");
    toHdfs(config, interpreted, metadata, numberOfShards)
        .write()
        .mode(SaveMode.Overwrite)
        .parquet(outputPath + "/" + OCCURRENCE_HDFS);
  }

  /**
   * Quick test of running JavaScript with GraalJS: calls {@link #JS_FUNCTION} from {@link
   * #JS_SCRIPT} for every interpreted occurrence, passing its verbatim record as JSON, and converts
   * the returned JS object into a {@link JsResult}.
   *
   * @return the converted results
   */
  public static Dataset<JsResult> runJsTest(
      SparkSession spark, PipelinesConfig config, String datasetId, int attempt) {

    String outputPath = String.format("%s/%s/%d", config.getOutputPath(), datasetId, attempt);

    // fail fast on the driver if the script is missing, invalid or lacks the function
    try (JsRunner ignored = JsRunner.create(JS_SCRIPT, JS_FUNCTION)) {
      log.info("JavaScript function {} loaded from {}", JS_FUNCTION, JS_SCRIPT);
    }

    sparkLog(spark, "jsTest", "Running JavaScript function " + JS_FUNCTION);
    Dataset<JsResult> results =
        loadSimpleInterpreted(spark, outputPath)
            .mapPartitions(
                (MapPartitionsFunction<Occurrence, JsResult>)
                    occurrences -> {
                      // one context per partition: contexts are neither thread-safe nor
                      // serializable, and values must be copied before the context closes
                      List<JsResult> out = new ArrayList<>();
                      try (JsRunner js = JsRunner.create(JS_SCRIPT, JS_FUNCTION)) {
                        while (occurrences.hasNext()) {
                          Value value = js.execute(occurrences.next().getVerbatim());
                          out.add(JsResult.fromValue(value));
                        }
                      }
                      return out.iterator();
                    },
                Encoders.bean(JsResult.class))
            .cache();

    Row stats =
        results
            .agg(
                count(lit(1)),
                coalesce(sum("coreTermsCount"), lit(0L)),
                coalesce(sum(when(col("hasCoordinates"), 1).otherwise(0)), lit(0L)))
            .first();
    log.info(
        "JavaScript test for dataset {}: {} records, {} core terms, {} with coordinates",
        datasetId,
        stats.getLong(0),
        stats.getLong(1),
        stats.getLong(2));
    results.limit(3).collectAsList().forEach(r -> log.info("JavaScript result sample: {}", r));
    return results;
  }

  /** Helper to load the simple interpreted occurrences from disk. */
  private static Dataset<Occurrence> loadSimpleInterpreted(SparkSession spark, String outputPath) {
    return spark
        .read()
        .parquet(outputPath + "/" + SIMPLE_OCCURRENCE)
        .as(Encoders.bean(Occurrence.class));
  }

  private static void generateOutputs(
      SparkSession spark,
      PipelinesConfig config,
      int numberOfShards,
      Dataset<Occurrence> interpreted,
      MetadataRecord metadata,
      String outputPath) {
    // write parquet for elastic
    sparkLog(spark, "toJson", "Writing JSON output");
    toJson(interpreted, metadata, numberOfShards)
        .write()
        .mode(SaveMode.Overwrite)
        .parquet(outputPath + "/" + OCCURRENCE_JSON);

    // write parquet for hdfs view
    sparkLog(spark, "toHdfs", "Writing HDFS output");
    toHdfs(config, interpreted, metadata, numberOfShards)
        .write()
        .mode(SaveMode.Overwrite)
        .parquet(outputPath + "/" + OCCURRENCE_HDFS);
  }

  /**
   * Runs the interpretation pipeline.
   *
   * @param spark The Spark session
   * @param fs The Hadoop file system
   * @param config The pipelines configuration
   * @param datasetId The dataset ID
   * @param attempt The attempt number
   * @param numberOfShards The number of shards to repartition the data
   * @param tripletValid Whether all triplets are valid
   * @param occurrenceIdValid Whether all occurrence IDs are valid
   * @throws IOException If an I/O error occurs
   */
  public static void runInterpretation(
      SparkSession spark,
      FileSystem fs,
      PipelinesConfig config,
      String datasetId,
      int attempt,
      int numberOfShards,
      Boolean tripletValid,
      Boolean occurrenceIdValid,
      List<String> interpretTypes)
      throws Exception {

    Optional<OccurrenceInterpretType> interpretTypeOpt =
        (interpretTypes != null && interpretTypes.size() == 1)
            ? OccurrenceInterpretType.fromString(interpretTypes.get(0))
            : Optional.empty();

    if (interpretTypeOpt.isPresent()) {
      switch (interpretTypeOpt.get()) {
        case MULTI_TAXONOMY:
          log.info("Running only taxonomy interpretation");
          TaxonomyRefreshPipeline.runTaxonomy(
              spark, fs, config, datasetId, attempt, numberOfShards);
          return;
        case CLUSTERING:
          log.info("Running only clustering interpretation");
          ClusteringRefreshPipeline.runClustering(
              spark, fs, config, datasetId, attempt, numberOfShards);
          return;
        case REGEN_OUTPUTS:
          log.info("Running only output regeneration");
          regenOutput(spark, config, datasetId, attempt, numberOfShards);
          return;
        case REGEN_HDFS_OUTPUTS:
          log.info("Running only hdfs output regeneration");
          regenHdfsOutput(spark, config, datasetId, attempt, numberOfShards);
          return;
        case REGEN_JSON_OUTPUTS:
          log.info("Running only json output regeneration");
          regenJsonOutput(spark, config, datasetId, attempt, numberOfShards);
          return;
        case PHYLOGENY:
          log.info("Running only the phylogenetic trees");
          PhylogeneticTreePipeline.run(spark, fs, config, datasetId, attempt);
          return;
        case JS_TEST:
          log.info("Running JavaScript test");
          runJsTest(spark, config, datasetId, attempt);
          return;
        default:
          // no-op
      }
    }

    long start = System.currentTimeMillis();

    ThreadContext.put("datasetKey", datasetId);
    ThreadContext.put("attempt", String.valueOf(attempt));
    ThreadContext.put("step", StepType.VERBATIM_TO_INTERPRETED.name());

    log.info(
        "Starting interpretation with tripleValid: {}, occurrenceIdValid: {}",
        tripletValid,
        occurrenceIdValid);

    String inputPath = String.format("%s/%s/%d", config.getInputPath(), datasetId, attempt);
    String outputPath = String.format("%s/%s/%d", config.getOutputPath(), datasetId, attempt);

    // Load the extended records
    sparkLog(spark, "loadExtendedRecords", "Loading extended records");
    Dataset<ExtendedRecord> extendedRecords =
        loadExtendedRecords(spark, config, inputPath, outputPath, numberOfShards);

    // Process identifiers - persisting new identifiers
    sparkLog(spark, "processIdentifiers", "Processing identifiers");
    processIdentifiers(spark, fs, config, outputPath, datasetId, tripletValid, occurrenceIdValid);

    // load identifiers
    sparkLog(spark, "loadIdentifiers", "Loading identifiers");
    Dataset<IdentifierRecord> identifiers = loadIdentifiers(spark, outputPath);
    final long identifiersCount = identifiers.count();

    // check all identifier records have a valid internal ID
    sparkLog(spark, "checkIdentifiers", "Checking identifiers");
    checkIdentifiers(identifiers);

    // join extended records and identifiers
    sparkLog(spark, "joinRecordsAndIdentifiers", "Joining records and identifiers");
    Dataset<Occurrence> simpleRecords =
        joinRecordsAndIdentifiers(spark, extendedRecords, identifiers, outputPath);

    // a single call to the registry to get the dataset metadata
    final MetadataRecord metadata = getMetadataRecord(config, datasetId, attempt);

    // run all transforms
    sparkLog(spark, "runTransforms", "Running transforms");
    Dataset<Occurrence> interpreted =
        runTransforms(spark, config, simpleRecords, metadata, outputPath);

    // build the dataset's phylogenetic trees with the taxonomy of their nodes
    if (config.getPhylogenyConfig().isEnabled()) {
      sparkLog(spark, "phylogeny", "Building phylogenetic trees");
      PhylogeneticTreePipeline.run(spark, fs, config, datasetId, attempt);
    }

    // FIXME move to configuration
    Integer numberOfOutputShards = numberOfShards;
    if (identifiersCount > 50_000 && identifiersCount <= 100_000) {
      numberOfOutputShards = 2;
    } else if (identifiersCount <= 50_000) {
      numberOfOutputShards = 1;
    }

    // write parquet for elastic
    generateOutputs(spark, config, numberOfOutputShards, interpreted, metadata, outputPath);

    // cleanup intermediate parquet outputs
    HdfsConfigs hdfsConfigs =
        HdfsConfigs.create(config.getHdfsSiteConfig(), config.getCoreSiteConfig());
    FsUtils.deleteIfExist(hdfsConfigs, outputPath + "/" + EXTENDED_IDENTIFIERS);

    // write metrics to yaml
    writeMetricsYaml(
        fs,
        Map.of(
            PipelinesVariables.Metrics.BASIC_RECORDS_COUNT, identifiersCount,
            PipelinesVariables.Metrics.UNIQUE_GBIF_IDS_COUNT, identifiersCount),
        outputPath + "/" + METRICS_FILENAME);

    ThreadContext.put("datasetKey", datasetId);
    log.info(timeAndRecPerSecond("interpretation", start, identifiersCount));
  }

  private static void checkIdentifiers(Dataset<IdentifierRecord> identifiers) {

    Dataset<IdentifierRecord> missingId =
        identifiers.filter(
            new FilterFunction<IdentifierRecord>() {
              @Override
              public boolean call(IdentifierRecord identifierRecord) throws Exception {
                return identifierRecord.getInternalId() == null;
              }
            });

    long recordsWithEmptyInternalId = missingId.count();
    if (recordsWithEmptyInternalId > 0) {
      IdentifierRecord record = missingId.first();
      log.warn(
          "Records with empty internal "
              + IDENTIFIERS
              + ": "
              + recordsWithEmptyInternalId
              + ". "
              + "Example record: "
              + record.toString());
    }
  }

  /**
   * Joins the extended records with their corresponding identifiers and creates a simple occurrence
   * record containing only the id, verbatim and identifier fields.
   *
   * @param spark The Spark session.
   * @param extendedRecords The dataset of extended records.
   * @param identifiers The dataset of identifier records.
   * @param outputPath The output path for checkpointing.
   * @return The dataset of simple occurrence records.
   */
  private static Dataset<Occurrence> joinRecordsAndIdentifiers(
      SparkSession spark,
      Dataset<ExtendedRecord> extendedRecords,
      Dataset<IdentifierRecord> identifiers,
      String outputPath) {

    Dataset<Occurrence> occurrences =
        extendedRecords
            .as("extendedRecord")
            .joinWith(identifiers, extendedRecords.col("id").equalTo(identifiers.col("id")))
            .map(
                (MapFunction<Tuple2<ExtendedRecord, IdentifierRecord>, Occurrence>)
                    row -> {
                      ExtendedRecord er = row._1;
                      IdentifierRecord ir = row._2;
                      return Occurrence.builder()
                          .id(er.getId())
                          .coreId(er.getCoreId())
                          .internalId(ir.getInternalId())
                          .verbatim(MAPPER.writeValueAsString(er))
                          .identifier(MAPPER.writeValueAsString(ir))
                          .build();
                    },
                Encoders.bean(Occurrence.class))
            // only include records with ids
            .filter((FilterFunction<Occurrence>) occurrence -> occurrence.getInternalId() != null)
            .dropDuplicates("internalId");

    occurrences.write().mode(SaveMode.Overwrite).parquet(outputPath + "/" + EXTENDED_IDENTIFIERS);
    return spark
        .read()
        .parquet(outputPath + "/" + EXTENDED_IDENTIFIERS)
        .as(Encoders.bean(Occurrence.class));
  }

  /**
   * Retrieves the metadata for the dataset from the metadata service.
   *
   * @param config The pipelines configuration.
   * @param datasetId The dataset ID.
   * @return The metadata record for the dataset.
   */
  static MetadataRecord getMetadataRecord(
      PipelinesConfig config, String datasetId, Integer attempt) {
    final MetadataRecord metadata = MetadataRecord.newBuilder().setDatasetKey(datasetId).build();
    if (config.isBypassRegistry()) {
      // Validator runs use validation UUIDs that are not registered datasets, so there
      // is no registry metadata to fetch (the call would 404). Use the minimal record.
      log.debug("Registry bypassed, skip dataset metadata interpretation for {}", datasetId);
      return metadata;
    }
    MetadataServiceClient metadataServiceClient =
        MetadataServiceClient.create(config.getGbifApi(), config.getContent());
    MetadataInterpreter.interpret(metadataServiceClient, datasetId, attempt, metadata);
    return metadata;
  }

  /**
   * Runs all the transforms on the simple records to produce fully interpreted occurrence records.
   *
   * @param config The pipelines configuration.
   * @param simpleRecords The dataset of simple occurrence records.
   * @param metadata The metadata record for the dataset.
   * @return The dataset of fully interpreted occurrence records.
   */
  private static Dataset<Occurrence> runTransforms(
      SparkSession spark,
      PipelinesConfig config,
      Dataset<Occurrence> simpleRecords,
      MetadataRecord metadata,
      String outputPath) {

    // Set up our transforms
    DefaultValuesTransform defaultValuesTransform = DefaultValuesTransform.create(config, metadata);
    MultiTaxonomyTransform taxonomyTransform = MultiTaxonomyTransform.create(config);
    LocationTransform locationTransform = LocationTransform.create(config);
    GrscicollTransform grscicollTransform = GrscicollTransform.create(config);
    TemporalTransform temporalTransform = TemporalTransform.create(config);
    BasicTransform basicTransform = BasicTransform.create(config);
    DnaDerivedDataTransform dnaDerivedDataTransform = DnaDerivedDataTransform.create(config);
    MultimediaTransform multimediaTransform = MultimediaTransform.create(config);
    ImageTransform imageTransform = ImageTransform.create(config);
    AudubonTransform audubonTransform = AudubonTransform.create(config);
    ClusteringTransform clusteringTransform = ClusteringTransform.create(config);

    // Loop over all records and interpret them
    Dataset<Occurrence> interpreted =
        simpleRecords.map(
            (MapFunction<Occurrence, Occurrence>)
                simpleRecord -> {
                  ExtendedRecord er =
                      MAPPER.readValue(simpleRecord.getVerbatim(), ExtendedRecord.class);
                  IdentifierRecord idr =
                      MAPPER.readValue(simpleRecord.getIdentifier(), IdentifierRecord.class);

                  // Apply all transforms
                  ExtendedRecord verbatim = defaultValuesTransform.convert(er);
                  MultiTaxonRecord tr = taxonomyTransform.convert(er);
                  LocationRecord lr = locationTransform.convert(er, metadata);
                  GrscicollRecord gr = grscicollTransform.convert(er, metadata);
                  TemporalRecord ter = temporalTransform.convert(er);
                  BasicRecord br = basicTransform.convert(er);
                  DnaDerivedDataRecord dr = dnaDerivedDataTransform.convert(er);
                  MultimediaRecord mr = multimediaTransform.convert(er);
                  ImageRecord ir = imageTransform.convert(er);
                  AudubonRecord ar = audubonTransform.convert(er);
                  ClusteringRecord cr = clusteringTransform.convert(idr);

                  // merge the multimedia records
                  MultimediaRecord mmr = MultimediaConverter.merge(mr, ir, ar);

                  return Occurrence.builder()
                      .id(simpleRecord.getId())
                      .coreId(simpleRecord.getCoreId())
                      .identifier(simpleRecord.getIdentifier())
                      .verbatim(MAPPER.writeValueAsString(verbatim))
                      .basic(MAPPER.writeValueAsString(br))
                      .taxon(MAPPER.writeValueAsString(tr))
                      .location(MAPPER.writeValueAsString(lr))
                      .grscicoll(MAPPER.writeValueAsString(gr))
                      .temporal(MAPPER.writeValueAsString(ter))
                      .dnaDerivedData(MAPPER.writeValueAsString(dr))
                      .multimedia(MAPPER.writeValueAsString(mmr))
                      .clustering(MAPPER.writeValueAsString(cr))
                      .build();
                },
            Encoders.bean(Occurrence.class));

    try {
      clusteringTransform.close();
    } catch (Exception ex) {
      log.error(ex.getMessage(), ex);
    }

    // write simple interpreted records to disk
    interpreted.write().mode(SaveMode.Overwrite).parquet(outputPath + "/" + SIMPLE_OCCURRENCE);

    return spark
        .read()
        .parquet(outputPath + "/" + SIMPLE_OCCURRENCE)
        .as(Encoders.bean(Occurrence.class));
  }

  /**
   * Loads extended records from the AVRO. Filters out records without core terms and extensions not
   * in the allowed list. Re-partitions the dataset to the specified number of shards. Writes the
   * filtered extended records to Parquet.
   *
   * @param spark The Spark session
   * @param config The pipelines configuration
   * @param inputPath Path to the verbatim AVRO files
   * @param outputPath Path to write the filtered Parquet files
   * @param numberOfShards Number of shards to repartition the dataset
   * @return The filtered and repartitioned dataset of extended records
   */
  public static Dataset<ExtendedRecord> loadExtendedRecords(
      SparkSession spark,
      PipelinesConfig config,
      String inputPath,
      String outputPath,
      int numberOfShards) {

    final Set<String> allowExtensions =
        Optional.ofNullable(config.getExtensionsAllowedForVerbatimSet())
            .orElse(Collections.emptySet());

    Dataset<ExtendedRecord> extended =
        spark
            .read()
            .format("parquet")
            .load(inputPath + "/" + OCCURRENCE_VERBATIM)
            .as(Encoders.bean(ExtendedRecord.class))
            .filter(
                (FilterFunction<ExtendedRecord>) er -> er != null && !er.getCoreTerms().isEmpty())
            .map(
                (MapFunction<ExtendedRecord, ExtendedRecord>)
                    er -> {
                      Map<String, List<Map<String, String>>> extensions = new HashMap<>();
                      er.getExtensions().entrySet().stream()
                          .filter(es -> allowExtensions.contains(es.getKey()))
                          .filter(es -> !es.getValue().isEmpty())
                          .forEach(
                              es -> {
                                // data cleaning here
                                String key = es.getKey();
                                List<Map<String, String>> values = es.getValue();
                                List<Map<String, String>> cleanedValues = new ArrayList<>();
                                for (Map<String, String> record : values) {
                                  Map<String, String> recordCleaned = new HashMap<>();
                                  for (Map.Entry<String, String> field : record.entrySet()) {
                                    if (field.getValue() != null) {
                                      String cleanedValue = cleanVerbatim(field.getValue());
                                      recordCleaned.put(field.getKey(), cleanedValue);
                                    }
                                  }
                                  cleanedValues.add(recordCleaned);
                                }
                                extensions.put(key, cleanedValues);
                              });
                      return ExtendedRecord.newBuilder()
                          .setId(er.getId())
                          .setCoreId(er.getId())
                          .setCoreTerms(er.getCoreTerms())
                          .setExtensions(extensions)
                          .build();
                    },
                Encoders.bean(ExtendedRecord.class))
            .repartition(numberOfShards);

    // write to parquet for downstream steps
    extended.write().mode(SaveMode.Overwrite).parquet(outputPath + "/" + VERBATIM_EXT_FILTERED);
    // reload
    return spark
        .read()
        .parquet(outputPath + "/" + VERBATIM_EXT_FILTERED)
        .as(Encoders.bean(ExtendedRecord.class));
  }

  private static void sparkLog(SparkSession spark, String groupId, String message) {
    spark.sparkContext().setJobGroup(groupId, message, true);
  }

  private static Dataset<IdentifierRecord> loadIdentifiers(SparkSession spark, String outputPath) {
    return spark
        .read()
        .parquet(outputPath + "/" + IDENTIFIERS)
        .as(Encoders.bean(IdentifierRecord.class));
  }

  /**
   * Process and then reload identifiers if the /identifiers directory exists, then we assume that
   * the valid and absent identifiers are already present because of a previous interpretation run
   *
   * @param spark the spark session
   * @param config the pipelines config
   * @param outputPath the output path
   * @param datasetId the dataset id
   */
  public static void processIdentifiers(
      SparkSession spark,
      FileSystem fileSystem,
      PipelinesConfig config,
      String outputPath,
      String datasetId,
      boolean tripletValid,
      boolean occurrenceIdValid)
      throws IOException {

    Path identifiersPath = new Path(outputPath, IDENTIFIERS);
    Path successMarker = new Path(identifiersPath, "_SUCCESS");

    if (fileSystem.exists(identifiersPath) && fileSystem.exists(successMarker)) {
      log.debug("Skipping processing {} - re-using existing identifiers", IDENTIFIERS);
      return;
    }

    // load the valid identifiers - identifiers already present in hbase
    Dataset<IdentifierRecord> identifiers = loadValidIdentifiers(spark, outputPath);

    // persist the absent identifiers - records that need to be assigned an identifier
    // (i.e. added to hbase)
    Dataset<IdentifierRecord> newlyAdded =
        persistAbsentIdentifiers(
            spark, outputPath, config, datasetId, tripletValid, occurrenceIdValid);

    // merge the two datasets
    Dataset<IdentifierRecord> allIdentifiers = identifiers.union(newlyAdded);

    // write out the final identifiers
    allIdentifiers.write().mode(SaveMode.Overwrite).parquet(outputPath + "/" + IDENTIFIERS);
  }

  private static Dataset<IdentifierRecord> persistAbsentIdentifiers(
      SparkSession spark,
      String outputPath,
      PipelinesConfig config,
      String datasetId,
      boolean tripletValid,
      boolean occurrenceIdValid) {

    Dataset<IdentifierRecord> absentIdentifiers =
        spark
            .read()
            .parquet(outputPath + "/" + IDENTIFIERS + "_absent")
            .as(Encoders.bean(IdentifierRecord.class));

    GbifAbsentIdTransform absentIdTransform =
        GbifAbsentIdTransform.builder()
            .isTripletValid(tripletValid)
            .isOccurrenceIdValid(occurrenceIdValid)
            .useExtendedRecordId(false) // validator thing
            .generateIdIfAbsent(true)
            .keygenServiceSupplier(
                (SerializableSupplier<HBaseLockingKey>)
                    () -> KeygenServiceFactory.create(config, datasetId))
            .build();

    // Persist to HBase or any other storage
    Dataset<IdentifierRecord> persisted =
        absentIdentifiers.map(
            (MapFunction<IdentifierRecord, IdentifierRecord>) absentIdTransform::persist,
            Encoders.bean(IdentifierRecord.class));

    try {
      absentIdTransform.close();
    } catch (Exception ex) {
      log.error(ex.getMessage(), ex);
    }

    return persisted;
  }

  private static Dataset<IdentifierRecord> loadValidIdentifiers(
      SparkSession spark, String outputPath) {
    return spark
        .read()
        .parquet(outputPath + "/" + IDENTIFIERS + "_valid")
        .as(Encoders.bean(IdentifierRecord.class));
  }

  public static Dataset<Row> toJson(
      Dataset<Occurrence> records, MetadataRecord metadataRecord, int numOfShards) {

    Dataset<OccurrenceJsonRecord> dataset =
        records.map(
            (MapFunction<Occurrence, OccurrenceJsonRecord>)
                record -> {
                  OccurrenceJsonConverter c =
                      OccurrenceJsonConverter.builder()
                          .metadata(metadataRecord)
                          .verbatim(MAPPER.readValue(record.getVerbatim(), ExtendedRecord.class))
                          .basic(MAPPER.readValue(record.getBasic(), BasicRecord.class))
                          .location(MAPPER.readValue(record.getLocation(), LocationRecord.class))
                          .temporal(MAPPER.readValue(record.getTemporal(), TemporalRecord.class))
                          .multiTaxon(MAPPER.readValue(record.getTaxon(), MultiTaxonRecord.class))
                          .grscicoll(MAPPER.readValue(record.getGrscicoll(), GrscicollRecord.class))
                          .identifier(
                              MAPPER.readValue(record.getIdentifier(), IdentifierRecord.class))
                          .multimedia(
                              MAPPER.readValue(record.getMultimedia(), MultimediaRecord.class))
                          .dnaDerivedData(
                              MAPPER.readValue(
                                  record.getDnaDerivedData(), DnaDerivedDataRecord.class))
                          .clustering(
                              MAPPER.readValue(record.getClustering(), ClusteringRecord.class))
                          .build();

                  return c.convert();
                },
            Encoders.bean(OccurrenceJsonRecord.class));

    // for small datasets, to reduce the number of small files created, we coalesce to a single
    // shard
    dataset = dataset.coalesce(numOfShards);

    // hack to serialize these 2 DNA fields with the proper casing. The getter of these fields is
    // like getNFraction and that is interpreted as an acronym following the java beans conventions:
    // https://github.com/gbif/pipelines/issues/1374
    StructType nucleotideSchema =
        (StructType)
            ((ArrayType) dataset.schema().apply("nucleotideSequence").dataType()).elementType();

    return dataset.withColumn(
        "nucleotideSequence",
        transform(
            col("nucleotideSequence"),
            element -> {
              Column[] fields =
                  Arrays.stream(nucleotideSchema.fieldNames())
                      .map(
                          name -> {
                            if (name.equals("NFraction"))
                              return element.getField(name).alias("nFraction");
                            if (name.equals("NRunsCapped"))
                              return element.getField(name).alias("nRunsCapped");
                            return element.getField(name).alias(name);
                          })
                      .toArray(Column[]::new);
              return struct(fields);
            }));
  }

  public static Dataset<Row> toHdfs(
      PipelinesConfig config,
      Dataset<Occurrence> records,
      MetadataRecord metadataRecord,
      int numshards) {

    Dataset<OccurrenceHdfsRecord> dataset =
        records.map(
            (MapFunction<Occurrence, OccurrenceHdfsRecord>)
                record -> {
                  OccurrenceHdfsRecordConverter c =
                      OccurrenceHdfsRecordConverter.builder()
                          .metadataRecord(metadataRecord)
                          .extendedRecord(
                              MAPPER.readValue(record.getVerbatim(), ExtendedRecord.class))
                          .basicRecord(MAPPER.readValue(record.getBasic(), BasicRecord.class))
                          .locationRecord(
                              MAPPER.readValue(record.getLocation(), LocationRecord.class))
                          .temporalRecord(
                              MAPPER.readValue(record.getTemporal(), TemporalRecord.class))
                          .multiTaxonRecord(
                              MAPPER.readValue(record.getTaxon(), MultiTaxonRecord.class))
                          .grscicollRecord(
                              MAPPER.readValue(record.getGrscicoll(), GrscicollRecord.class))
                          .identifierRecord(
                              MAPPER.readValue(record.getIdentifier(), IdentifierRecord.class))
                          .multimediaRecord(
                              MAPPER.readValue(record.getMultimedia(), MultimediaRecord.class))
                          .dnaDerivedDataRecord(
                              MAPPER.readValue(
                                  record.getDnaDerivedData(), DnaDerivedDataRecord.class))
                          .clusteringRecord(
                              MAPPER.readValue(record.getClustering(), ClusteringRecord.class))
                          .build();

                  return c.convert();
                },
            Encoders.bean(OccurrenceHdfsRecord.class));

    if (!hasClassifications(config)) {
      return dataset.toDF();
    }

    // for small datasets, to reduce the number of small files created, we coalesce to a single
    // shard
    return withClassificationColumns(config, dataset.toDF()).coalesce(numshards);
  }

  private static boolean hasClassifications(PipelinesConfig config) {
    return config.getTableBuildConfig() != null
        && config.getTableBuildConfig().getClassifications() != null
        && !config.getTableBuildConfig().getClassifications().isEmpty();
  }

  /**
   * Adds a struct column per configured classification (e.g. "gbif_classification") derived from
   * the classification maps of an {@link OccurrenceHdfsRecord} dataframe.
   */
  public static Dataset<Row> withClassificationColumns(
      PipelinesConfig config, Dataset<Row> hdfsRecords) {
    if (!hasClassifications(config)) {
      return hdfsRecords;
    }

    Map<String, String> uuidToColumnPrefix = config.getTableBuildConfig().getClassifications();

    Dataset<Row> withClassifications = hdfsRecords;

    for (Map.Entry<String, String> uuidToColumn : uuidToColumnPrefix.entrySet()) {

      String uuid = uuidToColumn.getKey();
      String columnPrefix = uuidToColumn.getValue();

      Column classification = element_at(col("classificationdetails"), lit(uuid));
      Column taxonomicStatus = element_at(col("taxonomicstatuses"), lit(uuid));
      Column taxonomicIssue = element_at(col("taxonomicissues"), lit(uuid));
      Column taxonKeys = element_at(col("classifications"), lit(uuid));

      // construct a new struct column of the form "gbif_classification" or "ncbi_classification"
      // based on the column prefix
      String newStructName = columnPrefix + "_classification";

      withClassifications =
          withClassifications.withColumn(
              newStructName,
              struct(
                  element_at(classification, lit("taxonkey")).as("taxonkey"),
                  element_at(classification, lit("scientificname")).as("scientificname"),
                  element_at(classification, lit("acceptedtaxonkey")).as("acceptedtaxonkey"),
                  element_at(classification, lit("acceptednameusageid")).as("acceptednameusageid"),
                  element_at(classification, lit("acceptedscientificname"))
                      .as("acceptedscientificname"),
                  element_at(classification, lit("genericname")).as("genericname"),
                  element_at(classification, lit("specificepithet")).as("specificepithet"),
                  element_at(classification, lit("infraspecificepithet"))
                      .as("infraspecificepithet"),
                  element_at(classification, lit("infragenericepithet")).as("infragenericepithet"),
                  element_at(classification, lit("taxonrank")).as("taxonrank"),
                  element_at(classification, lit("kingdomkey")).as("kingdomkey"),
                  element_at(classification, lit("phylumkey")).as("phylumkey"),
                  element_at(classification, lit("classkey")).as("classkey"),
                  element_at(classification, lit("orderkey")).as("orderkey"),
                  element_at(classification, lit("superfamilykey")).as("superfamilykey"),
                  element_at(classification, lit("familykey")).as("familykey"),
                  element_at(classification, lit("subfamilykey")).as("subfamilykey"),
                  element_at(classification, lit("tribekey")).as("tribekey"),
                  element_at(classification, lit("subtribekey")).as("subtribekey"),
                  element_at(classification, lit("genuskey")).as("genuskey"),
                  element_at(classification, lit("subgenuskey")).as("subgenuskey"),
                  element_at(classification, lit("specieskey")).as("specieskey"),
                  element_at(classification, lit("kingdom")).as("kingdom"),
                  element_at(classification, lit("phylum")).as("phylum"),
                  element_at(classification, lit("class")).as("class"),
                  element_at(classification, lit("order")).as("order"),
                  element_at(classification, lit("superfamily")).as("superfamily"),
                  element_at(classification, lit("family")).as("family"),
                  element_at(classification, lit("subfamily")).as("subfamily"),
                  element_at(classification, lit("tribe")).as("tribe"),
                  element_at(classification, lit("subtribe")).as("subtribe"),
                  element_at(classification, lit("genus")).as("genus"),
                  element_at(classification, lit("subgenus")).as("subgenus"),
                  element_at(classification, lit("species")).as("species"),
                  element_at(classification, lit("iucnredlistcategory")).as("iucnredlistcategory"),
                  split(element_at(classification, lit("environments")), ",").as("environments"),
                  taxonKeys.as("taxonkeys"),
                  coalesce(taxonomicIssue, array().cast("array<string>")).as("taxonomicissue"),
                  taxonomicStatus.as("taxonomicstatus")));
    }
    return withClassifications;
  }
}
