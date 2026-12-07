package org.gbif.pipelines.spark;

import static org.gbif.pipelines.spark.Directories.PHYLOGENETICS;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.ChecklistKvConfig;
import org.gbif.pipelines.core.config.model.KvConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.WsConfig;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

/**
 * Runs {@link PhylogeneticTreePipeline} locally as the pipeline does, against the real services of
 * the test environment: the registry's phylogeny endpoints and the name matching service of
 * api.gbif-test.org. No cluster or HBase needed.
 *
 * <p>The occurrences are read from a copy of an attempt's {@code simple_occurrence} folder, with
 * the pipeline's layout: {@code hdfs dfs -get <outputPath>/<datasetKey>/<attempt>/simple_occurrence
 * <input>/<datasetKey>/<attempt>/}.
 *
 * <p>Disabled, as it needs the network: run it from the IDE.
 *
 * <p>Options, as environment variables, e.g. {@code export phylogeny_datasetKey=...}:
 *
 * <ul>
 *   <li>{@code phylogeny_datasetKey}: {@code f1aa8c50-3c61-4046-acac-9564ee26c323} by default
 *   <li>{@code phylogeny_attempt}: 1 by default
 *   <li>{@code phylogeny_input}: the copied folders, {@code src/test/resources/phylogenetics} by
 *       default. The output is written there, as in the cluster, next to {@code simple_occurrence}:
 *       the CSVs and metadata.json to {@code <datasetKey>/<attempt>/phylogenetics} and the metrics
 *       to {@code <datasetKey>/<attempt>/phylogeny.yml}
 *   <li>{@code phylogeny_api}: {@code https://api.gbif-test.org/} by default
 * </ul>
 */
@Slf4j
@Disabled
class PhylogeneticTreePipelineHarness {

  private static final String ENV_PREFIX = "phylogeny_";

  /**
   * It requires to download the simple_occurrence parquet files of the dataset to the input dir.
   */
  @Test
  void runAgainstTestEnvironment() throws Exception {
    String datasetKey = env("datasetKey", "f1aa8c50-3c61-4046-acac-9564ee26c323");
    int attempt = Integer.parseInt(env("attempt", "1"));
    Path input = path("input", "src/test/resources/phylogenetics");

    PipelinesConfig config = config(env("api", "https://api.gbif-test.org/"));
    config.setOutputPath(input.toString());
    config.getPhylogenyConfig().setEnabled(true);

    try (SparkSession spark = SparkTestSession.createBuilder().appName("harness").getOrCreate()) {
      PhylogeneticTreePipeline.run(
          spark, FileSystem.getLocal(new Configuration()), config, datasetKey, attempt);
    }
    log.info("Metrics: {}", input.resolve(datasetKey + "/" + attempt + "/phylogeny.yml"));
    log.info("Trees: {}", input.resolve(datasetKey + "/" + attempt + "/" + PHYLOGENETICS));
  }

  /** The environment variable {@code phylogeny_<name>}, or the default if it isn't set. */
  private static String env(String name, String defaultValue) {
    return Objects.requireNonNullElse(System.getenv(ENV_PREFIX + name), defaultValue);
  }

  private static Path path(String name, String defaultPath) {
    return Paths.get(env(name, defaultPath)).toAbsolutePath();
  }

  /** REST-only config: no ZooKeeper, so the matching and geocode stores call the API directly. */
  private static PipelinesConfig config(String api) {
    WsConfig gbifApi = new WsConfig();
    gbifApi.setWsUrl(api);

    ChecklistKvConfig matching = new ChecklistKvConfig();
    matching.setChecklistKeys(List.of(OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY));
    matching.setCountryChecklistKeyMap(Map.of());
    matching.setWs(new KvConfig());

    PipelinesConfig config = new PipelinesConfig();
    config.setGbifApi(gbifApi);
    config.setNameUsageMatchingService(matching);
    config.setGeocode(new KvConfig());
    return config;
  }
}
