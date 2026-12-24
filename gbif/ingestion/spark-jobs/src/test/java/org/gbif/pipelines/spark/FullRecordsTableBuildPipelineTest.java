package org.gbif.pipelines.spark;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.spark.records.RecordsTableWriter.RecordType;
import org.gbif.pipelines.spark.util.FullBuildUtils.DirectoryScanResult;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.junit.Test;

public class FullRecordsTableBuildPipelineTest {

  @Test
  public void datasetsAreBatchedByRecordCount() {
    Map<String, Integer> attempts = Map.of("a", 1, "b", 2, "c", 3, "d", 4, "e", 5);
    Map<String, Long> counts = Map.of("a", 40L, "b", 50L, "c", 30L, "e", 10L);

    List<Map<String, Integer>> batches =
        FullRecordsTableBuildPipeline.batches(attempts, counts, 100);

    // d has no records and joins the batch being built
    assertEquals(List.of(Map.of("a", 1, "b", 2), Map.of("c", 3, "d", 4, "e", 5)), batches);
  }

  @Test
  public void largeDatasetsAreBatchesOfTheirOwn() {
    Map<String, Integer> attempts = Map.of("a", 1, "b", 1, "c", 1);
    Map<String, Long> counts = Map.of("a", 10L, "b", 500L, "c", 10L);

    List<Map<String, Integer>> batches =
        FullRecordsTableBuildPipeline.batches(attempts, counts, 100);

    assertEquals(List.of(Map.of("a", 1), Map.of("b", 1), Map.of("c", 1)), batches);
  }

  @Test
  public void datasetKeysAreReadFromThePaths() {
    assertEquals(
        Map.of("d1", "hdfs://ha-nn/data/ingest/d1/3/json/"),
        FullRecordsTableBuildPipeline.datasetPaths(List.of("hdfs://ha-nn/data/ingest/d1/3/json/")));
  }

  @Test
  public void datasetKeysAreTrimmedAndDistinct() {
    assertEquals(
        Set.of("d1", "d2"),
        FullRecordsTableBuildPipeline.datasetKeys(List.of(" d2", "d1", "d2 ", "")));
    assertTrue(FullRecordsTableBuildPipeline.datasetKeys(List.of()).isEmpty());
  }

  @Test
  public void onlyTheGivenDatasetsAreLoaded() {
    String root = "hdfs://ha-nn/data/ingest/";
    DirectoryScanResult scan =
        new DirectoryScanResult(
            List.of(root + "d1/3/json/", root + "d2/1/json/", root + "d3/7/json/"),
            Map.of("d1", 3, "d2", 1, "d3", 7));

    // d4 has no successful interpretation and is skipped
    DirectoryScanResult selected =
        FullRecordsTableBuildPipeline.selectDatasets(scan, Set.of("d1", "d3", "d4"));

    assertEquals(List.of(root + "d1/3/json/", root + "d3/7/json/"), selected.successfulPaths());
    assertEquals(Map.of("d1", 3, "d3", 7), selected.datasetAttemptMap());
  }

  @Test
  public void sourceDirectoryDependsOnTheRecordType() {
    assertEquals(
        Directories.OCCURRENCE_JSON,
        FullRecordsTableBuildPipeline.sourceDirectory(null, RecordType.OCCURRENCE));
    assertEquals(
        Directories.EVENT_JSON,
        FullRecordsTableBuildPipeline.sourceDirectory(null, RecordType.EVENT));
    assertEquals("other", FullRecordsTableBuildPipeline.sourceDirectory("other", RecordType.EVENT));
  }

  @Test
  public void removedRecordsAreOnlyDeletedWhenTheIndexCantReturnThem() {
    assertFalse(FullRecordsTableBuildPipeline.commits(false, false, false));
    assertTrue(FullRecordsTableBuildPipeline.commits(true, false, false));
    assertTrue(FullRecordsTableBuildPipeline.commits(false, true, false));
    assertTrue(FullRecordsTableBuildPipeline.commits(false, false, true));
  }

  @Test
  public void schemasOfDatasetsAreMerged() throws Exception {
    SparkSession spark = SparkTestSession.create();
    try {
      String dir = Files.createTempDirectory("records-documents").toUri().toString();
      String older = dir + "/d1/1/json";
      String newer = dir + "/d2/1/json";
      spark.sql("SELECT 'd1' AS datasetKey, 1L AS key").write().parquet(older);
      spark.sql("SELECT 'd2' AS datasetKey, 2L AS key, 'new' AS addedField").write().parquet(newer);

      // whichever file a schema is read from, the field only the newer dataset has is kept
      for (String[] paths : new String[][] {{older, newer}, {newer, older}}) {
        Dataset<Row> documents = FullRecordsTableBuildPipeline.readDocuments(spark, paths);
        Set<String> fields =
            Arrays.stream(documents.schema().fieldNames()).collect(Collectors.toSet());
        assertEquals(Set.of("datasetKey", "key", "addedField"), fields);
        assertEquals(
            "new", documents.where("datasetKey = 'd2'").select("addedField").first().getString(0));
      }
    } finally {
      spark.close();
    }
  }
}
