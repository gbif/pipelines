package org.gbif.pipelines.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.Map;
import lombok.SneakyThrows;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FullDnaTaxonomyRefreshPipelineTest {

  /** Creates the _SUCCESS of the simple occurrences of the attempt, modified at the given time. */
  private static void writeSimpleOccurrences(
      Path outputPath, String datasetKey, String attempt, long modificationTime) throws Exception {
    Path dir =
        Files.createDirectories(
            outputPath.resolve(datasetKey).resolve(attempt).resolve(Directories.SIMPLE_OCCURRENCE));
    Path success = Files.createFile(dir.resolve("_SUCCESS"));
    Files.setLastModifiedTime(success, FileTime.fromMillis(modificationTime));
  }

  /** Creates the parquet files of an output of the attempt directory. */
  private static void writeParquetFiles(Path attemptPath, String output, int files)
      throws Exception {
    Path dir = Files.createDirectories(attemptPath.resolve(output));
    for (int i = 0; i < files; i++) {
      Files.createFile(dir.resolve(String.format("part-%05d.snappy.parquet", i)));
    }
    Files.createFile(dir.resolve("_SUCCESS"));
  }

  private static PipelinesConfig config(Path outputPath) {
    PipelinesConfig config = new PipelinesConfig();
    config.setOutputPath(outputPath.toString());
    return config;
  }

  /**
   * As the full builds, the latest attempt is the one with the newest _SUCCESS, not the highest.
   */
  @Test
  void latestAttemptIsTheNewestSimpleOccurrences(@TempDir Path outputPath) throws Exception {
    writeSimpleOccurrences(outputPath, "dataset", "10", 1_000);
    // e.g. an older attempt reprocessed after the newer one
    writeSimpleOccurrences(outputPath, "dataset", "2", 2_000);
    // a newer attempt without simple occurrences, e.g. its interpretation failed before them
    Files.createDirectories(outputPath.resolve("dataset").resolve("11"));
    // a dataset without simple occurrences
    Files.createDirectories(outputPath.resolve("missing-dataset").resolve("1"));

    assertEquals(
        Map.of("dataset", 2),
        FullDnaTaxonomyRefreshPipeline.findLatestAttempts(getLocalFs(), config(outputPath)));
  }

  /** The outputs are regenerated, so an attempt without them is taken, not an older one. */
  @Test
  void latestAttemptWithoutOutputsIsTaken(@TempDir Path outputPath) throws Exception {
    writeSimpleOccurrences(outputPath, "dataset", "2", 1_000);
    writeParquetFiles(outputPath.resolve("dataset").resolve("2"), Directories.OCCURRENCE_JSON, 1);
    writeParquetFiles(outputPath.resolve("dataset").resolve("2"), Directories.OCCURRENCE_HDFS, 1);
    // e.g. a previous run failed while writing the outputs, the overwrite deleted them first
    writeSimpleOccurrences(outputPath, "dataset", "3", 2_000);

    assertEquals(
        Map.of("dataset", 3),
        FullDnaTaxonomyRefreshPipeline.findLatestAttempts(getLocalFs(), config(outputPath)));
  }

  @Test
  void dnaDatasetKeysAreDistinct() {
    SparkSession spark = SparkTestSession.create();
    spark
        .createDataset(List.of("dataset-1", "dataset-2", "dataset-1"), Encoders.STRING())
        .toDF("datasetkey")
        .createOrReplaceTempView("dna_derived_data");

    List<String> datasetKeys =
        FullDnaTaxonomyRefreshPipeline.getDnaDatasetKeys(spark, "dna_derived_data");

    assertEquals(List.of("dataset-1", "dataset-2"), datasetKeys.stream().sorted().toList());
  }

  @Test
  void unsuccessfulDatasetsAreWrittenWithTheirReason(@TempDir Path dir) throws Exception {
    Path file = dir.resolve("unsuccessful.txt");
    FileSystem fs = FileSystem.getLocal(new Configuration());

    FullDnaTaxonomyRefreshPipeline.writeUnsuccessfulDatasets(
        fs, file.toString(), List.of("skipped-1", "skipped-2"), List.of("failed-1"));

    assertEquals(
        List.of("skipped-1,MISSING", "skipped-2,MISSING", "failed-1,FAILED"),
        Files.readAllLines(file));
  }

  @Test
  void noUnsuccessfulDatasetsWritesAnEmptyFile(@TempDir Path dir) throws Exception {
    Path file = dir.resolve("unsuccessful.txt");
    Files.writeString(file, "old-dataset,FAILED\n");
    FileSystem fs = FileSystem.getLocal(new Configuration());

    FullDnaTaxonomyRefreshPipeline.writeUnsuccessfulDatasets(
        fs, file.toString(), List.of(), List.of());

    assertEquals(List.of(), Files.readAllLines(file));
  }

  @Test
  void numberOfShardsIsTheNumberOfJsonFiles(@TempDir Path attemptPath) {
    FileSystem fs = getLocalFs();
    writeOutputs(attemptPath, 2, 3);

    assertEquals(2, FullDnaTaxonomyRefreshPipeline.getNumberOfShards(fs, attemptPath.toString()));
  }

  @Test
  void numberOfShardsIsTheNumberOfHdfsFilesWithoutJson(@TempDir Path attemptPath) {
    FileSystem fs = getLocalFs();
    writeOutputs(attemptPath, 0, 3);

    assertEquals(3, FullDnaTaxonomyRefreshPipeline.getNumberOfShards(fs, attemptPath.toString()));
  }

  @Test
  void oneShardWithoutOutputs(@TempDir Path attemptPath) {
    assertEquals(
        1, FullDnaTaxonomyRefreshPipeline.getNumberOfShards(getLocalFs(), attemptPath.toString()));
  }

  @SneakyThrows
  private static FileSystem getLocalFs() {
    return FileSystem.getLocal(new Configuration());
  }

  @SneakyThrows
  private static void writeOutputs(Path attemptPath, int jsonFiles, int hdfsFiles) {
    if (jsonFiles > 0) {
      writeParquetFiles(attemptPath, Directories.OCCURRENCE_JSON, jsonFiles);
    }
    writeParquetFiles(attemptPath, Directories.OCCURRENCE_HDFS, hdfsFiles);
  }
}
