package org.gbif.pipelines.spark.diag;

import static org.gbif.pipelines.spark.Directories.EVENT_PARQUET_EXPORT;
import static org.gbif.pipelines.spark.Directories.PARQUET_EXPORT;
import static org.gbif.pipelines.spark.Directories.SIMPLE_EVENT_WITH_DERIVED;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.io.avro.EventCoreRecord;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.AttemptResult;
import org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.DirectoryUploader;
import org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.Options;
import org.gbif.pipelines.spark.diag.SimpleOccurrenceMigrationPipeline.Status;
import org.gbif.pipelines.spark.export.ParquetExport;
import org.gbif.pipelines.spark.pojo.legacy.LegacyEvent;
import org.gbif.pipelines.spark.pojo.legacy.LegacyOccurrence;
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
  private static final String DWC = "http://rs.tdwg.org/dwc/terms/";
  private static final String MOF = "http://rs.tdwg.org/dwc/terms/MeasurementOrFact";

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
  public void migratesLegacyAttemptsAndWritesTheExports() throws Exception {
    Map<String, String> uploads = new LinkedHashMap<>();
    String ingest = tmp.getRoot().getAbsolutePath() + "/ingest";
    String output = tmp.getRoot().getAbsolutePath() + "/output";

    // A: latest attempt 2 is migrated, 1 is not
    writeLegacy(ingest, DATASET_A, 1, legacy("old", 1, "DK"));
    writeLegacy(
        ingest,
        DATASET_A,
        2,
        legacy("r3", 30, "ES"),
        legacy("r1", 10, "US"),
        legacy("r2", 20, "US"));
    // B: occurrences and events
    writeLegacy(ingest, DATASET_B, 7, legacy("b1", 100, "FR"));
    writeLegacyEvents(ingest, DATASET_B, 7, legacyEvent("e2", null), legacyEvent("e1", "e2"));

    List<AttemptResult> results =
        SimpleOccurrenceMigrationPipeline.run(
            spark,
            List.of(DATASET_A, DATASET_B),
            options(ingest, output).uploader(recorder(uploads)).build());

    assertEquals(2, results.size());
    AttemptResult a = results.get(0);
    assertEquals("2", a.getAttempt());
    assertEquals(Status.MIGRATED, a.getStatus());
    assertEquals(Status.ABSENT, a.getEventStatus());
    assertEquals(3, a.getRecords());
    assertEquals(List.of(PARQUET_EXPORT), a.getExports());

    AttemptResult b = results.get(1);
    assertEquals(Status.MIGRATED, b.getStatus());
    assertEquals(Status.MIGRATED, b.getEventStatus());
    assertEquals(1, b.getRecords());
    assertEquals(2, b.getEvents());
    assertEquals(List.of(PARQUET_EXPORT, EVENT_PARQUET_EXPORT), b.getExports());

    // typed simple records next to the exports, input untouched, older attempt not migrated
    String outA = output + "/" + DATASET_A + "/2/";
    assertFalse(
        SimpleRecordLoader.isLegacyJson(spark.read().parquet(outA + SIMPLE_OCCURRENCE).schema()));
    assertTrue(
        SimpleRecordLoader.isLegacyJson(
            spark.read().parquet(ingest + "/" + DATASET_A + "/2/" + SIMPLE_OCCURRENCE).schema()));
    assertFalse(new File(output + "/" + DATASET_A + "/1").exists());

    // the occurrence export (not sorted: the rows are ordered here), verbatim terms and extension
    // rows as columns
    String exportA = outA + PARQUET_EXPORT;
    assertTrue(new File(exportA, ParquetExport.SUCCESS).exists());
    assertTrue(new File(exportA, ParquetExport.MANIFEST).exists());
    assertEquals(
        List.of(10L, 20L, 30L),
        spark
            .read()
            .parquet(exportA + "/occurrence")
            .orderBy("gbifID")
            .select("gbifID")
            .as(Encoders.LONG())
            .collectAsList());
    assertEquals(
        List.of("US", "US", "ES"),
        spark
            .read()
            .parquet(exportA + "/occurrence")
            .orderBy("gbifID")
            .select("countryCode")
            .as(Encoders.STRING())
            .collectAsList());
    List<Row> verbatim =
        spark
            .read()
            .parquet(exportA + "/verbatim")
            .orderBy("gbifID")
            .select("gbifID", "occurrenceID")
            .collectAsList();
    assertEquals(3, verbatim.size());
    assertEquals("occ-r1", verbatim.get(0).getString(1));
    List<Row> mof =
        spark
            .read()
            .parquet(exportA + "/extensions/measurement_or_fact")
            .orderBy("gbifID", "rowNumber")
            .select("gbifID", "rowNumber", "measurementType")
            .collectAsList();
    assertEquals(6, mof.size());
    assertEquals(10L, mof.get(0).getLong(0));
    assertEquals("length", mof.get(0).getString(2));
    assertEquals("mass", mof.get(1).getString(2));

    // the event export (not sorted)
    String exportB = output + "/" + DATASET_B + "/7/" + EVENT_PARQUET_EXPORT;
    assertEquals(
        List.of("e1", "e2"),
        spark
            .read()
            .parquet(exportB + "/event")
            .orderBy("eventID")
            .select("eventID")
            .as(Encoders.STRING())
            .collectAsList());
    assertEquals(
        "e2",
        spark
            .read()
            .parquet(exportB + "/event")
            .where("eventID = 'e1'")
            .select("parentEventID")
            .as(Encoders.STRING())
            .first());
    assertTrue(new File(exportB + "/verbatim").exists());

    // S3: the exports, keyed by dataset and attempt
    assertEquals(
        Map.of(
            DATASET_A + "/2", new File(exportA).getAbsolutePath(),
            DATASET_B + "/7",
                new File(output + "/" + DATASET_B + "/7/" + PARQUET_EXPORT).getAbsolutePath(),
            DATASET_B + "/7/" + EVENT_PARQUET_EXPORT, new File(exportB).getAbsolutePath()),
        uploads);

    // re-run: output already typed, the exports are written again
    List<AttemptResult> rerun =
        SimpleOccurrenceMigrationPipeline.run(
            spark, List.of(DATASET_B), options(ingest, output).build());
    assertEquals(Status.ALREADY_TYPED, rerun.get(0).getStatus());
    assertEquals(Status.ALREADY_TYPED, rerun.get(0).getEventStatus());
    assertEquals(1, rerun.get(0).getRecords());
  }

  @Test
  public void migratesInPlaceAndAllAttempts() throws Exception {
    String ingest = tmp.getRoot().getAbsolutePath() + "/ingest";
    writeLegacy(ingest, DATASET_A, 1, legacy("r1", 1, "DK"));
    writeLegacy(ingest, DATASET_A, 2, legacy("r1", 1, "DK"), legacy("r2", 2, "SE"));

    List<AttemptResult> results =
        SimpleOccurrenceMigrationPipeline.run(
            spark,
            SimpleOccurrenceMigrationPipeline.listDatasetKeys(
                spark.sparkContext().hadoopConfiguration(), ingest),
            options(ingest, ingest).allAttempts(true).build());

    assertEquals(
        List.of(Status.MIGRATED, Status.MIGRATED),
        results.stream().map(AttemptResult::getStatus).collect(Collectors.toList()));
    assertEquals(1, results.get(0).getRecords());
    assertEquals(2, results.get(1).getRecords());
    assertFalse(
        new File(
                ingest
                    + "/"
                    + DATASET_A
                    + "/2/"
                    + SIMPLE_OCCURRENCE
                    + SimpleOccurrenceMigrationPipeline.MIGRATION_TEMP_SUFFIX)
            .exists());
    assertTrue(
        new File(ingest + "/" + DATASET_A + "/2/" + PARQUET_EXPORT + "/occurrence").exists());

    // already typed in place: nothing to migrate, the export is written again
    List<AttemptResult> rerun =
        SimpleOccurrenceMigrationPipeline.run(
            spark, List.of(DATASET_A), options(ingest, ingest).build());
    assertEquals(Status.ALREADY_TYPED, rerun.get(0).getStatus());
    assertEquals(2, rerun.get(0).getRecords());
  }

  @Test
  public void s3FailureIsReportedOrFailsTheAttempt() throws Exception {
    String ingest = tmp.getRoot().getAbsolutePath() + "/ingest";
    String output = tmp.getRoot().getAbsolutePath() + "/output";
    writeLegacy(ingest, DATASET_A, 1, legacy("r1", 1, "DK"));
    DirectoryUploader failing =
        (source, prefix, keep) -> {
          throw new IOException("bucket unavailable");
        };

    // failOnError off: migrated, the S3 failure is reported
    AttemptResult lenient =
        SimpleOccurrenceMigrationPipeline.run(
                spark, List.of(DATASET_A), options(ingest, output).uploader(failing).build())
            .get(0);
    assertEquals(Status.MIGRATED, lenient.getStatus());
    assertTrue(lenient.getS3Prefixes().isEmpty());
    assertEquals(DATASET_A + "/1: bucket unavailable", lenient.getS3Error());

    // failOnError on: the attempt fails
    AttemptResult strict =
        SimpleOccurrenceMigrationPipeline.run(
                spark,
                List.of(DATASET_A),
                options(ingest, output)
                    .uploader(failing)
                    .failOnS3Error(true)
                    .overwrite(true)
                    .build())
            .get(0);
    assertEquals(Status.FAILED, strict.getStatus());
  }

  private static Options.OptionsBuilder options(String ingest, String output) {
    return Options.builder().ingestPath(ingest).outputPath(output).config(new PipelinesConfig());
  }

  /** Records prefix -> uploaded local directory. */
  private static DirectoryUploader recorder(Map<String, String> uploads) {
    return (source, prefix, keep) ->
        uploads.put(prefix, new File(source.toUri().getPath()).getPath());
  }

  private static LegacyOccurrence legacy(String id, long gbifId, String countryCode)
      throws Exception {
    ExtendedRecord er =
        ExtendedRecord.newBuilder()
            .setId(id)
            .setCoreTerms(Map.of(DWC + "occurrenceID", "occ-" + id, DWC + "country", "x"))
            .setExtensions(
                Map.of(
                    MOF,
                    List.of(
                        Map.of(DWC + "measurementType", "length"),
                        Map.of(DWC + "measurementType", "mass"))))
            .build();
    return LegacyOccurrence.builder()
        .id(id)
        .internalId(Long.toString(gbifId))
        .identifier(
            MAPPER.writeValueAsString(
                IdentifierRecord.newBuilder()
                    .setId(id)
                    .setInternalId(Long.toString(gbifId))
                    .build()))
        .location(
            MAPPER.writeValueAsString(
                LocationRecord.newBuilder().setId(id).setCountryCode(countryCode).build()))
        .verbatim(MAPPER.writeValueAsString(er))
        .build();
  }

  private static LegacyEvent legacyEvent(String id, String parent) throws Exception {
    ExtendedRecord er =
        ExtendedRecord.newBuilder()
            .setId(id)
            .setCoreTerms(
                parent == null
                    ? Map.of(DWC + "eventID", id)
                    : Map.of(DWC + "eventID", id, DWC + "parentEventID", parent))
            .build();
    return LegacyEvent.builder()
        .id(id)
        .internalId("h-" + id)
        .identifier(
            MAPPER.writeValueAsString(
                IdentifierRecord.newBuilder().setId(id).setInternalId("h-" + id).build()))
        .eventCore(
            MAPPER.writeValueAsString(
                EventCoreRecord.newBuilder().setId(id).setParentEventID(parent).build()))
        .verbatim(MAPPER.writeValueAsString(er))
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

  private static void writeLegacyEvents(
      String root, String datasetKey, int attempt, LegacyEvent... records) {
    spark
        .createDataset(new ArrayList<>(List.of(records)), Encoders.bean(LegacyEvent.class))
        .write()
        .mode(SaveMode.Overwrite)
        .parquet(root + "/" + datasetKey + "/" + attempt + "/" + SIMPLE_EVENT_WITH_DERIVED);
  }
}
