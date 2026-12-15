package org.gbif.pipelines.spark.diag;

import static org.gbif.pipelines.spark.Directories.SIMPLE_EVENT;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;
import static org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.COUNTRY_SPLITS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.AttemptResult;
import org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.DirectoryUploader;
import org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.Options;
import org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.Status;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.pojo.legacy.LegacyOccurrence;
import org.gbif.pipelines.spark.schema.ParquetSchemas;
import org.gbif.pipelines.spark.util.CountrySplitUtil;
import org.gbif.pipelines.spark.util.MapperUtil;
import org.gbif.pipelines.spark.util.SimpleRecordLoader;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class SimpleOccurrenceMigrationPipelineTest {

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private static final String DATASET_A = "508089ca-ddb4-4112-b2cb-cb1bff8f39ad";
  private static final String DATASET_B = "168f92f9-8738-4959-8d42-e98cd18a7746";
  private static final ObjectMapper MAPPER = MapperUtil.MAPPER_NON_EMPTY;

  private static SparkSession spark;

  @BeforeClass
  public static void setUp() {
    spark = SparkTestSession.createBuilder().appName("simple-occurrence-migration").getOrCreate();
  }

  @AfterClass
  public static void tearDown() {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  public void migratesToOtherRootAndSplitsLargeDatasets() throws Exception {
    Map<String, String> uploads = new LinkedHashMap<>();
    String ingest = tmp.getRoot().getAbsolutePath() + "/ingest";
    String output = tmp.getRoot().getAbsolutePath() + "/output";

    // A: 5 records (over the threshold of 3), latest attempt 2 is migrated
    writeLegacy(ingest, DATASET_A, 1, legacy("old", "DK"));
    writeLegacy(
        ingest,
        DATASET_A,
        2,
        legacy("r1", "US"),
        legacy("r2", "us"),
        legacy("r3", "ES"),
        legacy("r4", null),
        legacy("r5", " "));
    // B: 2 records, under the threshold, with events
    writeLegacy(ingest, DATASET_B, 7, legacy("b1", "FR"), legacy("b2", "DE"));
    String eventsB = ingest + "/" + DATASET_B + "/7/" + SIMPLE_EVENT;
    spark.createDataset(List.of("e1"), Encoders.STRING()).write().parquet(eventsB);

    List<AttemptResult> results =
        SimpleOccurrenceMigrationPipeline.run(
            spark,
            List.of(DATASET_A, DATASET_B),
            options(ingest, output, 3L).uploader(recorder(uploads)).build());

    assertEquals(2, results.size());
    AttemptResult a = results.get(0);
    assertEquals("2", a.getAttempt());
    assertEquals(Status.MIGRATED, a.getStatus());
    assertEquals(5, a.getRecords());
    assertEquals(Set.of("US", "ES", "UNKNOWN"), a.getCountries());

    AttemptResult b = results.get(1);
    assertEquals(Status.MIGRATED, b.getStatus());
    assertEquals(2, b.getRecords());
    assertTrue(b.getCountries().isEmpty());

    // <uuid>/<attempt>/ layout kept, input untouched, older attempt not migrated
    String outA = output + "/" + DATASET_A + "/2/";
    assertTyped(outA + SIMPLE_OCCURRENCE, 5);
    assertTrue(new File(outA + SIMPLE_OCCURRENCE, ParquetSchemas.DESCRIPTOR_FILE).exists());
    assertTrue(
        SimpleRecordLoader.isLegacyJson(
            spark.read().parquet(ingest + "/" + DATASET_A + "/2/" + SIMPLE_OCCURRENCE).schema()));
    assertFalse(new File(output + "/" + DATASET_A + "/1").exists());
    assertTyped(output + "/" + DATASET_B + "/7/" + SIMPLE_OCCURRENCE, 2);
    assertFalse(new File(output + "/" + DATASET_B + "/7/country_splits").exists());

    // one directory per uppercased country, each with the full Occurrence schema
    String splits = outA + COUNTRY_SPLITS;
    assertEquals(Set.of("ES", "UNKNOWN", "US"), dirs(splits));
    assertEquals(Set.of("r1", "r2"), ids(splits + "/US"));
    assertEquals(Set.of("r3"), ids(splits + "/ES"));
    assertEquals(Set.of("r4", "r5"), ids(splits + "/UNKNOWN"));
    assertEquals(
        Encoders.bean(Occurrence.class).schema().fieldNames().length,
        spark.read().parquet(splits + "/US").schema().fieldNames().length);
    assertTrue(new File(splits + "/US", "_SUCCESS").exists());
    assertTrue(new File(splits + "/US", ParquetSchemas.DESCRIPTOR_FILE).exists());
    assertFalse(new File(outA + "country_splits/_occurrence_tmp").exists());

    // S3: both upload simple_occurrence, the split dataset also uploads its country directories,
    // and B's events are uploaded from the input attempt (A has none)
    assertEquals(
        Map.of(
            DATASET_A + "/2/Occurrence", new File(outA + SIMPLE_OCCURRENCE).getAbsolutePath(),
            DATASET_A + "/2/country_splits/Occurrence", new File(splits).getAbsolutePath(),
            DATASET_B + "/7/Occurrence",
                new File(output + "/" + DATASET_B + "/7/" + SIMPLE_OCCURRENCE).getAbsolutePath(),
            DATASET_B + "/7/Event", new File(eventsB).getAbsolutePath()),
        uploads);
    assertEquals(
        List.of(DATASET_A + "/2/Occurrence", DATASET_A + "/2/country_splits/Occurrence"),
        a.getS3Prefixes());
    assertEquals(List.of(DATASET_B + "/7/Occurrence", DATASET_B + "/7/Event"), b.getS3Prefixes());

    // re-run: output already typed, skipped
    List<AttemptResult> rerun =
        SimpleOccurrenceMigrationPipeline.run(
            spark, List.of(DATASET_B), options(ingest, output, 3L).build());
    assertEquals(Status.ALREADY_TYPED, rerun.get(0).getStatus());
  }

  @Test
  public void migratesInPlaceAndAllAttempts() throws Exception {
    String ingest = tmp.getRoot().getAbsolutePath() + "/ingest";
    writeLegacy(ingest, DATASET_A, 1, legacy("r1", "DK"));
    writeLegacy(ingest, DATASET_A, 2, legacy("r1", "DK"), legacy("r2", "SE"));

    List<AttemptResult> results =
        SimpleOccurrenceMigrationPipeline.run(
            spark,
            SimpleOccurrenceMigrationPipeline.listDatasetKeys(
                spark.sparkContext().hadoopConfiguration(), ingest),
            options(ingest, ingest, 1L).allAttempts(true).build());

    assertEquals(
        List.of(Status.MIGRATED, Status.MIGRATED),
        results.stream().map(AttemptResult::getStatus).collect(Collectors.toList()));
    assertTyped(ingest + "/" + DATASET_A + "/1/" + SIMPLE_OCCURRENCE, 1);
    assertTyped(ingest + "/" + DATASET_A + "/2/" + SIMPLE_OCCURRENCE, 2);
    assertFalse(
        new File(
                ingest + "/" + DATASET_A + "/2/" + SimpleOccurrenceMigrationPipeline.MIGRATION_TEMP)
            .exists());
    assertTrue(results.get(0).getCountries().isEmpty());
    assertEquals(Set.of("DK", "SE"), results.get(1).getCountries());

    // already typed in place: nothing to do
    List<AttemptResult> rerun =
        SimpleOccurrenceMigrationPipeline.run(
            spark, List.of(DATASET_A), options(ingest, ingest, 10L).build());
    assertEquals(Status.ALREADY_TYPED, rerun.get(0).getStatus());
  }

  @Test
  public void s3FailureIsReportedOrFailsTheAttempt() throws Exception {
    String ingest = tmp.getRoot().getAbsolutePath() + "/ingest";
    String output = tmp.getRoot().getAbsolutePath() + "/output";
    writeLegacy(ingest, DATASET_A, 1, legacy("r1", "DK"));
    DirectoryUploader failing =
        (source, prefix) -> {
          throw new IOException("bucket unavailable");
        };

    // failOnError off: migrated, the S3 failure is reported
    AttemptResult lenient =
        SimpleOccurrenceMigrationPipeline.run(
                spark, List.of(DATASET_A), options(ingest, output, 10L).uploader(failing).build())
            .get(0);
    assertEquals(Status.MIGRATED, lenient.getStatus());
    assertTrue(lenient.getS3Prefixes().isEmpty());
    assertEquals(DATASET_A + "/1/Occurrence: bucket unavailable", lenient.getS3Error());

    // failOnError on: the attempt fails
    AttemptResult strict =
        SimpleOccurrenceMigrationPipeline.run(
                spark,
                List.of(DATASET_A),
                options(ingest, output, 10L).uploader(failing).failOnS3Error(true).build())
            .get(0);
    assertEquals(Status.FAILED, strict.getStatus());
  }

  @Test
  public void countrySplitIsRebalancedNotHashedByCountryAlone() throws Exception {
    String path = tmp.getRoot().getAbsolutePath() + "/typed";
    spark
        .createDataset(
            List.of(SimpleRecordLoader.fromLegacy(legacy("r1", "us"))),
            Encoders.bean(Occurrence.class))
        .write()
        .parquet(path);

    org.apache.spark.sql.Dataset<org.apache.spark.sql.Row> split =
        CountrySplitUtil.countrySplitFrame(spark.read().parquet(path), "UNKNOWN");

    // an unrecognised hint is dropped with only a warning, so check the plan
    String plan = split.queryExecution().analyzed().toString();
    assertTrue(plan, plan.contains("RebalancePartitions"));
    assertFalse(plan, plan.contains("RepartitionByExpression"));
    assertEquals("US", split.select("_country_split").as(Encoders.STRING()).first());
  }

  private static Options.OptionsBuilder options(String ingest, String output, long threshold) {
    return Options.builder()
        .ingestPath(ingest)
        .outputPath(output)
        .countrySplitThreshold(threshold)
        .unknownCountryDir("UNKNOWN");
  }

  /** Records prefix -> uploaded local directory. */
  private static DirectoryUploader recorder(Map<String, String> uploads) {
    return (source, prefix) -> uploads.put(prefix, new File(source.toUri().getPath()).getPath());
  }

  private void assertTyped(String path, long count) {
    assertFalse(SimpleRecordLoader.isLegacyJson(spark.read().parquet(path).schema()));
    List<Occurrence> occ =
        spark.read().parquet(path).as(Encoders.bean(Occurrence.class)).collectAsList();
    assertEquals(count, occ.size());
    for (Occurrence o : occ) {
      assertEquals(o.getId(), o.getIdentifier().getId());
      assertEquals("gbif-" + o.getId(), o.getIdentifier().getInternalId());
      assertEquals(o.getId(), o.getLocation().getId());
      assertNull(o.getBasic());
    }
  }

  private Set<String> ids(String path) {
    return spark.read().parquet(path).select("id").as(Encoders.STRING()).collectAsList().stream()
        .collect(Collectors.toSet());
  }

  private static Set<String> dirs(String path) {
    File[] files = new File(path).listFiles(File::isDirectory);
    Set<String> names = new java.util.HashSet<>();
    for (File f : files) {
      names.add(f.getName());
    }
    return names;
  }

  private static LegacyOccurrence legacy(String id, String countryCode) throws Exception {
    return LegacyOccurrence.builder()
        .id(id)
        .internalId("gbif-" + id)
        .identifier(
            MAPPER.writeValueAsString(
                IdentifierRecord.newBuilder().setId(id).setInternalId("gbif-" + id).build()))
        .location(
            MAPPER.writeValueAsString(
                LocationRecord.newBuilder().setId(id).setCountryCode(countryCode).build()))
        .verbatim(MAPPER.writeValueAsString(Map.of("id", id)))
        .build();
  }

  private static void writeLegacy(
      String root, String datasetKey, int attempt, LegacyOccurrence... records) {
    List<LegacyOccurrence> list = new ArrayList<>(List.of(records));
    spark
        .createDataset(list, Encoders.bean(LegacyOccurrence.class))
        .write()
        .mode(SaveMode.Overwrite)
        .parquet(root + "/" + datasetKey + "/" + attempt + "/" + SIMPLE_OCCURRENCE);
  }
}
