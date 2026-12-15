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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;
import static org.gbif.pipelines.spark.util.PipelinesConfigUtil.loadConfig;
import static org.gbif.pipelines.spark.util.SparkUtil.getFileSystem;
import static org.gbif.pipelines.spark.util.SparkUtil.getSparkSession;

import com.beust.jcommander.JCommander;
import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import org.gbif.api.vocabulary.Extension;
import org.gbif.occurrence.download.hive.ExtensionTable;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.spark.util.PipelineArgs;
import org.gbif.pipelines.spark.util.TableUtil;
import org.gbif.pipelines.transform.MultiTaxonomyTransform;

/**
 * Builds the phylogenetic trees of every dataset whose occurrences reference a tree: the datasets
 * in the verbatim table of the Phylogenetic Material Citation extension. For each one, {@link
 * PhylogeneticTreePipeline} runs on the latest attempt with a complete {@code simple_occurrence}.
 *
 * <p>A dataset that fails is logged and the others still run. It runs outside the coordinator, so
 * there is no attempt cleanup, pipeline history or message. It shouldn't overlap with an on-demand
 * {@code PHYLOGENY} run of the same dataset, see {@link PhylogenyOutputWriter}.
 */
@Slf4j
public class PhylogeneticTreeBatchPipeline {

  private static final String SUCCESS_MARKER = "_SUCCESS";

  /** Datasets of the run: built, skipped without a complete attempt, or failed */
  record Result(List<String> built, List<String> skipped, List<String> failed) {}

  @Parameters(separators = "=")
  private static class Args extends PipelineArgs {

    @Parameter(
        names = "--failedDumpFilename",
        description =
            "Filename to dump the keys of the datasets that failed to in the rebuild path in HDFS,"
                + " one per line, to run them again")
    private String failedDumpFilename = "failed-phylogeny-datasets.txt";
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
      // with the Hive metastore, where the Iceberg tables are, as the table build
      spark =
          getSparkSession(
              args.master, args.appName, config, TableBuildPipeline::configSparkSession);
      fileSystem = getFileSystem(spark, config);
      Result result = run(spark, fileSystem, config);
      writeFailed(
          fileSystem, config.getRebuildPath() + "/" + args.failedDumpFilename, result.failed());
    } finally {
      if (fileSystem != null) {
        fileSystem.close();
      }
      if (spark != null) {
        spark.stop();
        spark.close();
      }
    }
    System.exit(0);
  }

  /** Builds the trees of the datasets of the extension table. */
  static Result run(SparkSession spark, FileSystem fs, PipelinesConfig config) throws IOException {
    if (config.isBypassRegistry()) {
      log.info("Registry bypassed, skip phylogenetic trees");
      return new Result(List.of(), List.of(), List.of());
    }
    String table = extensionTable(config);
    List<String> datasetKeysToRun = getDatasetKeysToRun(spark, table);
    log.info(
        "Building the phylogenetic trees of {} datasets of {}", datasetKeysToRun.size(), table);
    return run(
        spark,
        fs,
        config,
        datasetKeysToRun,
        MetadataServiceClient.create(config.getGbifApi()),
        PhylogeneticTreePipeline.labelMatcher(MultiTaxonomyTransform.create(config)));
  }

  /**
   * Builds the trees of the given datasets, one after the other, with a registry client and a label
   * matcher shared by all of them.
   */
  static Result run(
      SparkSession spark,
      FileSystem fs,
      PipelinesConfig config,
      List<String> datasetKeys,
      MetadataServiceClient registry,
      MapFunction<String, PhylogenyTaxonomy> matchLabel)
      throws IOException {
    Result result = new Result(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
    for (String datasetKey : datasetKeys) {
      OptionalInt attempt = latestAttempt(fs, config.getOutputPath(), datasetKey);
      if (attempt.isEmpty()) {
        log.warn(
            "Skipping {}, no attempt with {}/{}", datasetKey, SIMPLE_OCCURRENCE, SUCCESS_MARKER);
        result.skipped().add(datasetKey);
        continue;
      }
      try {
        PhylogeneticTreePipeline.run(
            spark, fs, config, datasetKey, attempt.getAsInt(), registry, matchLabel);
        result.built().add(datasetKey);
      } catch (Exception e) {
        // e.g. the registry or the matching service failed for this dataset, the others still run
        log.error("Phylogenetic trees of {} failed", datasetKey, e);
        result.failed().add(datasetKey);
      }
    }
    log.info(
        "Phylogenetic trees built for {} datasets, {} skipped, {} failed: {}",
        result.built().size(),
        result.skipped().size(),
        result.failed().size(),
        result.failed());
    return result;
  }

  /**
   * Writes the keys of the datasets that failed, one per line, so they can be run again. Written
   * also when none failed, so an empty file is a run without failures, not one of an earlier run.
   */
  static void writeFailed(FileSystem fs, String file, List<String> failed) throws IOException {
    Path path = new Path(file);
    try (Writer writer = new OutputStreamWriter(fs.create(path, true), UTF_8)) {
      for (String datasetKey : failed) {
        writer.write(datasetKey + "\n");
      }
    }
    log.info("{} failed datasets written to {}", failed.size(), path);
  }

  /**
   * The verbatim table of the extension, as the table build names it, e.g. {@code
   * prod.occurrence_ext_gbif_phylogeneticmaterialcitation}
   */
  static String extensionTable(PipelinesConfig config) {
    ExtensionTable table = new ExtensionTable(Extension.PHYLOGENETIC_MATERIAL_CITATION);
    return config.getHiveDB() + "." + TableUtil.verbatimExtensionTableName(table, "occurrence");
  }

  /** The datasets with rows in the table, sorted */
  static List<String> getDatasetKeysToRun(SparkSession spark, String table) {
    return spark
        .sql("SELECT DISTINCT datasetkey FROM " + table + " WHERE datasetkey IS NOT NULL")
        .as(Encoders.STRING())
        .collectAsList()
        .stream()
        .sorted()
        .toList();
  }

  /** The latest attempt of the dataset with a complete simple_occurrence, the step's input */
  static OptionalInt latestAttempt(FileSystem fs, String outputPath, String datasetKey)
      throws IOException {
    Path datasetDir = new Path(outputPath, datasetKey);
    if (!fs.exists(datasetDir)) {
      return OptionalInt.empty();
    }
    return Arrays.stream(fs.listStatus(datasetDir))
        .filter(FileStatus::isDirectory)
        .map(status -> status.getPath().getName())
        .filter(name -> name.matches("\\d{1,9}"))
        .filter(name -> isComplete(fs, new Path(datasetDir, name)))
        .mapToInt(Integer::parseInt)
        .max();
  }

  private static boolean isComplete(FileSystem fs, Path attemptDir) {
    try {
      return fs.exists(new Path(new Path(attemptDir, SIMPLE_OCCURRENCE), SUCCESS_MARKER));
    } catch (IOException e) {
      return false;
    }
  }
}
