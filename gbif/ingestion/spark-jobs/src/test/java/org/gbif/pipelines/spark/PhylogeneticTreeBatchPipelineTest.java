package org.gbif.pipelines.spark;

import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.phylogeny.PhylogenyTaxonomy;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.core.ws.metadata.response.PhylogenyFile;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PhylogeneticTreeBatchPipelineTest {

  private static final String WITHOUT_TREES = "13b0a6e8-0bb0-4b07-a9a3-6b8c7b7a2f11";
  private static final String NOT_INTERPRETED = "2c5f7d9e-4a1b-4c3d-8e6f-7a8b9c0d1e2f";
  private static final String FAILING = "3d6e8f0a-5b2c-4d4e-9f7a-8b9c0d1e2f3a";

  private static SparkSession spark;

  @BeforeAll
  static void setUp() {
    spark = SparkTestSession.createBuilder().appName("test").getOrCreate();
  }

  @AfterAll
  static void tearDown() {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  void extensionTableTest() {
    PipelinesConfig config = new PipelinesConfig();
    config.setHiveDB("prod");

    // as the table build names it
    assertEquals(
        "prod.occurrence_ext_gbif_phylogeneticmaterialcitation",
        PhylogeneticTreeBatchPipeline.extensionTable(config));
  }

  @Test
  void datasetKeysTest() {
    spark
        .createDataset(Arrays.asList("b", "a", "b", null), Encoders.STRING())
        .toDF("datasetkey")
        .createOrReplaceTempView("phylogenetic_material_citation");

    // distinct, sorted, without nulls
    assertEquals(
        List.of("a", "b"),
        PhylogeneticTreeBatchPipeline.getDatasetKeysToRun(spark, "phylogenetic_material_citation"));
  }

  @Test
  void latestAttemptTest(@TempDir Path dir) throws IOException {
    complete(dir, "d", "1");
    complete(dir, "d", "2");
    // being interpreted, or failed
    Files.createDirectories(dir.resolve("d/3/" + SIMPLE_OCCURRENCE));
    Files.createDirectories(dir.resolve("d/phylogenetics"));

    assertEquals(
        OptionalInt.of(2),
        PhylogeneticTreeBatchPipeline.latestAttempt(local(), dir.toString(), "d"));
    assertEquals(
        OptionalInt.empty(),
        PhylogeneticTreeBatchPipeline.latestAttempt(local(), dir.toString(), "missing"));
  }

  @Test
  void runTest(@TempDir Path dir) throws IOException {
    complete(dir, WITHOUT_TREES, "4");
    complete(dir, FAILING, "1");
    PipelinesConfig config = new PipelinesConfig();
    config.setOutputPath(dir.toString());

    // no dataset has trees, and the registry fails for one
    MetadataServiceClient registry =
        new MetadataServiceClient() {
          @Override
          public Optional<List<PhylogenyFile>> getPhylogenyFiles(String datasetKey) {
            if (datasetKey.equals(FAILING)) {
              throw new IllegalStateException("registry down");
            }
            return Optional.of(List.of());
          }
        };

    PhylogeneticTreeBatchPipeline.Result result =
        PhylogeneticTreeBatchPipeline.run(
            spark,
            local(),
            config,
            List.of(WITHOUT_TREES, NOT_INTERPRETED, FAILING),
            registry,
            label -> new PhylogenyTaxonomy());

    // the failure doesn't stop the others
    assertEquals(List.of(WITHOUT_TREES), result.built());
    assertEquals(List.of(NOT_INTERPRETED), result.skipped());
    assertEquals(List.of(FAILING), result.failed());
    // the metrics of the attempt that was read
    assertTrue(
        Files.exists(
            dir.resolve(WITHOUT_TREES + "/4/" + PhylogeneticTreePipeline.METRICS_FILENAME)));
  }

  @Test
  void writeFailedTest(@TempDir Path dir) throws IOException {
    Path file = dir.resolve("failed.txt");

    PhylogeneticTreeBatchPipeline.writeFailed(
        local(), file.toString(), List.of(FAILING, NOT_INTERPRETED));
    assertEquals(List.of(FAILING, NOT_INTERPRETED), Files.readAllLines(file));

    // a run without failures leaves an empty file, not the failures of the previous one
    PhylogeneticTreeBatchPipeline.writeFailed(local(), file.toString(), List.of());
    assertEquals(List.of(), Files.readAllLines(file));
  }

  /** An attempt with a complete simple_occurrence */
  private static void complete(Path dir, String datasetKey, String attempt) throws IOException {
    Path simpleOccurrence =
        Files.createDirectories(dir.resolve(datasetKey + "/" + attempt + "/" + SIMPLE_OCCURRENCE));
    Files.createFile(simpleOccurrence.resolve("_SUCCESS"));
  }

  private static FileSystem local() throws IOException {
    return FileSystem.getLocal(new Configuration());
  }
}
