package org.gbif.pipelines.spark.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

public class MixedSchemaReaderTest {

  private static SparkSession spark;

  @BeforeClass
  public static void start() {
    spark = SparkTestSession.create();
  }

  @AfterClass
  public static void stop() {
    spark.close();
  }

  @Test
  public void floatFieldsWidenedToDoubleAreRead() throws Exception {
    String dir = Files.createTempDirectory("mixed-schemas").toUri().toString();
    String older = dir + "/d1/1/json";
    String newer = dir + "/d2/1/json";
    String olderNull = dir + "/d3/1/json";
    // the range was float before pipelines#1455, the score is float in both versions
    spark
        .sql(
            "SELECT 'd1' AS datasetKey, CAST(0.5 AS FLOAT) AS score, named_struct('lithostratigraphy',"
                + " 'l1', 'range', named_struct('gt', CAST(1.5 AS FLOAT), 'lte', CAST(2.5 AS FLOAT)))"
                + " AS geologicalContext")
        .write()
        .parquet(older);
    spark
        .sql(
            "SELECT 'd3' AS datasetKey, CAST(0.5 AS FLOAT) AS score, CAST(NULL AS"
                + " STRUCT<lithostratigraphy: STRING, range: STRUCT<gt: FLOAT, lte: FLOAT>>) AS"
                + " geologicalContext")
        .write()
        .parquet(olderNull);
    spark
        .sql(
            "SELECT 'd2' AS datasetKey, CAST(0.5 AS FLOAT) AS score, named_struct('lithostratigraphy',"
                + " 'l2', 'range', named_struct('gt', CAST(3.5 AS DOUBLE), 'lte', CAST(4.5 AS"
                + " DOUBLE))) AS geologicalContext, 'new' AS addedField")
        .write()
        .parquet(newer);

    // the plain merge fails
    Exception failure =
        assertThrows(
            Exception.class,
            () -> spark.read().option("mergeSchema", "true").parquet(older, newer).schema());
    assertTrue(MixedSchemaReader.isMergeFailure(failure));

    Dataset<Row> documents = MixedSchemaReader.read(spark, older, newer, olderNull);

    StructType range =
        (StructType)
            ((StructType) documents.schema().apply("geologicalContext").dataType())
                .apply("range")
                .dataType();
    assertEquals(DataTypes.DoubleType, range.apply("gt").dataType());
    assertEquals(DataTypes.DoubleType, range.apply("lte").dataType());
    assertEquals(DataTypes.FloatType, documents.schema().apply("score").dataType());

    Map<String, Row> rows =
        documents
            .selectExpr(
                "datasetKey",
                "geologicalContext.lithostratigraphy",
                "geologicalContext.range.gt",
                "geologicalContext.range.lte",
                "addedField",
                "geologicalContext IS NULL")
            .collectAsList()
            .stream()
            .collect(java.util.stream.Collectors.toMap(r -> r.getString(0), r -> r));
    assertEquals(
        List.of("l1", 1.5d, 2.5d),
        List.of(rows.get("d1").get(1), rows.get("d1").get(2), rows.get("d1").get(3)));
    assertNull(rows.get("d1").get(4));
    assertEquals(
        List.of("l2", 3.5d, 4.5d, "new"),
        List.of(
            rows.get("d2").get(1),
            rows.get("d2").get(2),
            rows.get("d2").get(3),
            rows.get("d2").get(4)));
    assertTrue(rows.get("d3").getBoolean(5));
  }

  @Test
  public void otherFailuresAreNotMergeFailures() {
    assertEquals(false, MixedSchemaReader.isMergeFailure(new IllegalStateException("x")));
  }

  @Test
  public void onlyFieldsOfBothTypesConflict() {
    assertEquals(
        Set.of("a.b"),
        MixedSchemaReader.conflicting(
            List.of(
                Map.of("a.b", "FLOAT", "c", "FLOAT"),
                Map.of("a.b", "DOUBLE", "c", "FLOAT", "d", "DOUBLE"))));
  }
}
