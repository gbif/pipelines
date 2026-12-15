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

import static org.gbif.pipelines.spark.ArgsConstants.UNSUCCESSFUL_DUMP_FILENAME;
import static org.gbif.pipelines.spark.Directories.OCCURRENCE_HDFS;
import static org.gbif.pipelines.spark.Directories.OCCURRENCE_JSON;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;
import static org.gbif.pipelines.spark.util.FullBuildUtils.FAILED;
import static org.gbif.pipelines.spark.util.FullBuildUtils.MISSING;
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
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.logging.log4j.ThreadContext;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.util.FullBuildUtils;
import org.gbif.pipelines.spark.util.PipelineArgs;
import org.gbif.pipelines.spark.util.TableUtil;

/**
 * Reruns the DNA taxonomy for every dataset of the DNA derived data table, with the latest attempt
 * that has simple occurrences, and regenerates its json and hdfs outputs, as the full index and
 * table builds read those and not the simple occurrences. The Elasticsearch index and the tables
 * keep the old DNA taxonomy until a full index and table build is run afterwards.
 *
 * <p>The json and hdfs outputs are regenerated from the simple occurrences only, so an attempt
 * whose outputs are missing or partial, e.g. a previous run failed while writing them, is repaired.
 * They keep the number of shards of the existing outputs, as it was chosen for the size of the
 * dataset when it was interpreted.
 *
 * <p>The datasets without an attempt are skipped. A failed dataset doesn't stop the others, the run
 * fails at the end listing them. The skipped and failed datasets are written to a file for later
 * review.
 *
 * <p>Like the full index and table builds, it must run while the ingestion of occurrence datasets
 * is paused. Nothing locks the attempt directories, so an interpretation, a rerun or an incremental
 * table or index build of the same attempt running meanwhile can read partial outputs or leave the
 * attempt half written.
 */
@Slf4j
public class FullDnaTaxonomyRefreshPipeline {

  @Parameters(separators = "=")
  private static class Args extends PipelineArgs {

    @Parameter(
        names = UNSUCCESSFUL_DUMP_FILENAME,
        description =
            "Filename to dump the list of unsuccessful datasets to in HDFS for later review")
    private String unsuccessfulDumpFilename = "unsuccessful-dna-taxonomy-datasets.txt";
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

    try {
      /* ############ standard init block ########## */
      // the hive metastore is needed to read the DNA derived data table
      spark =
          getSparkSession(
              args.master, args.appName, config, TableBuildPipeline::configSparkSession);
      fileSystem = getFileSystem(spark, config);
      /* ############ standard init block - end ########## */

      runFullDnaTaxonomyRefresh(
          spark, fileSystem, config, config.getRebuildPath() + "/" + args.unsuccessfulDumpFilename);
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

  static void runFullDnaTaxonomyRefresh(
      SparkSession spark, FileSystem fs, PipelinesConfig config, String unsuccessfulDumpPath)
      throws IOException {

    String table = config.getHiveDB() + "." + TableUtil.dnaDerivedDataTableName("occurrence");
    List<String> datasetKeys = getDnaDatasetKeys(spark, table);
    log.info("Found {} datasets in {}", datasetKeys.size(), table);

    Map<String, Integer> latestAttempts =
        FullBuildUtils.getLatestAttemptFilePaths(fs, config, SIMPLE_OCCURRENCE + "/_SUCCESS")
            .datasetAttemptMap();

    List<String> skippedDatasetKeys = new ArrayList<>();
    List<String> failedDatasetKeys = new ArrayList<>();
    for (String datasetKey : datasetKeys) {
      Integer attempt = latestAttempts.get(datasetKey);
      if (attempt == null) {
        log.warn("Skipping dataset {}: no attempt with {}", datasetKey, SIMPLE_OCCURRENCE);
        skippedDatasetKeys.add(datasetKey);
        continue;
      }
      try {
        String outputPath = String.format("%s/%s/%d", config.getOutputPath(), datasetKey, attempt);
        int numberOfShards = getNumberOfShards(fs, outputPath);
        OccurrenceInterpretationPipeline.interpretDnaTaxonomyAndRegenOutput(
            spark, config, fs, datasetKey, attempt, numberOfShards);
      } catch (Exception ex) {
        log.error("DNA taxonomy failed for dataset {}", datasetKey, ex);
        failedDatasetKeys.add(datasetKey);
      }
    }
    ThreadContext.remove("datasetKey");

    log.info(
        "DNA taxonomy run for {} datasets, skipped: {}, failed: {}",
        datasetKeys.size() - skippedDatasetKeys.size() - failedDatasetKeys.size(),
        skippedDatasetKeys,
        failedDatasetKeys);
    writeUnsuccessfulDatasets(fs, unsuccessfulDumpPath, skippedDatasetKeys, failedDatasetKeys);
    if (!failedDatasetKeys.isEmpty()) {
      throw new IllegalStateException("DNA taxonomy failed for datasets " + failedDatasetKeys);
    }
  }

  /**
   * The number of shards of the existing outputs of the attempt: the parquet files of the json
   * output, or of the hdfs one if the json is missing, e.g. a previous run failed while writing it.
   * 1 if both are missing.
   */
  static int getNumberOfShards(FileSystem fs, String outputPath) {
    int shards = countParquetFiles(fs, outputPath + "/" + OCCURRENCE_JSON);
    if (shards == 0) {
      shards = countParquetFiles(fs, outputPath + "/" + OCCURRENCE_HDFS);
    }
    if (shards == 0) {
      log.warn("No json or hdfs output in {} to keep its number of shards, using 1", outputPath);
      shards = 1;
    }
    return shards;
  }

  /** The number of parquet files of the directory, 0 if it doesn't exist. */
  @SneakyThrows
  static int countParquetFiles(FileSystem fs, String dir) {
    FileStatus[] files = fs.globStatus(new Path(dir + "/*.parquet"));
    return files == null ? 0 : files.length;
  }

  /**
   * Writes a line per skipped or failed dataset, as datasetKey,reason, in the format of the full
   * builds: MISSING for the skipped ones and FAILED for the failed ones. The file is always
   * replaced, so an empty one means all the datasets were run.
   */
  @SneakyThrows
  static void writeUnsuccessfulDatasets(
      FileSystem fs, String path, List<String> skippedDatasetKeys, List<String> failedDatasetKeys) {
    try (FSDataOutputStream out = fs.create(new Path(path), true)) {
      for (String datasetKey : skippedDatasetKeys) {
        out.writeBytes(datasetKey + "," + MISSING + "\n");
      }
      for (String datasetKey : failedDatasetKeys) {
        out.writeBytes(datasetKey + "," + FAILED + "\n");
      }
    }
    log.info("Unsuccessful datasets written to {}", path);
  }

  /** The keys of the datasets that have DNA derived data. */
  static List<String> getDnaDatasetKeys(SparkSession spark, String table) {
    return spark
        .sql("SELECT DISTINCT datasetkey FROM " + table + " WHERE datasetkey IS NOT NULL")
        .as(Encoders.STRING())
        .collectAsList();
  }
}
