package org.gbif.pipelines.spark.export;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.io.avro.Multimedia;
import org.gbif.pipelines.io.avro.MultimediaRecord;
import org.gbif.pipelines.io.avro.RankedName;
import org.gbif.pipelines.io.avro.RankedNameWithAuthorship;
import org.gbif.pipelines.io.avro.TaxonRecord;
import org.gbif.pipelines.spark.Directories;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.schema.ParquetSchemas;
import org.gbif.pipelines.spark.util.SparkTestSession;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ParquetExportTest {

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private static final String DWC = "http://rs.tdwg.org/dwc/terms/";
  private static final String BACKBONE = "d7dddbf4-2cf0-4f39-9b2a-bb099caae36c";
  private static final String COL = "7ddf754f-d193-4cc9-b351-99906754a03b";
  private static final String MOF = "http://rs.tdwg.org/dwc/terms/MeasurementOrFact";
  private static final String MULTIMEDIA = "http://rs.gbif.org/terms/1.0/Multimedia";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static SparkSession spark;

  @BeforeClass
  public static void setUp() {
    spark = SparkTestSession.createBuilder().appName("parquet-export").getOrCreate();
  }

  @AfterClass
  public static void tearDown() {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  public void writesPlainTables() throws Exception {
    // 9 records, 2 per file: about 5 files; ids out of order, one record without extensions
    List<Occurrence> records = new ArrayList<>();
    long[] ids = {90, 10, 50, 30, 70, 20, 80, 40, 60};
    for (long id : ids) {
      records.add(occurrence(id, id != 40));
    }
    String attempt = tmp.getRoot().getAbsolutePath() + "/dataset/3";
    spark
        .createDataset(records, Encoders.bean(Occurrence.class))
        .repartition(3)
        .write()
        .parquet(attempt + "/" + Directories.SIMPLE_OCCURRENCE);
    Dataset<Occurrence> occurrences =
        spark
            .read()
            .parquet(attempt + "/" + Directories.SIMPLE_OCCURRENCE)
            .as(Encoders.bean(Occurrence.class));

    PipelinesConfig config = new PipelinesConfig();
    config.getParquetExportConfig().setRecordsPerFile(2);
    config.getParquetExportConfig().setCountrySplitThreshold(5);
    config.getTableBuildConfig().setClassifications(Map.of(BACKBONE, "gbif", COL, "col"));
    MetadataRecord metadata =
        MetadataRecord.newBuilder().setDatasetKey("dataset").setLicense("CC_BY_4_0").build();

    ParquetExport.writeOccurrenceExport(spark, config, occurrences, metadata, attempt);

    String root = attempt + "/" + Directories.PARQUET_EXPORT;
    assertTrue(new File(root, ParquetExport.SUCCESS).exists());
    JsonNode manifest =
        MAPPER.readTree(
            Files.readString(
                new File(root, ParquetExport.MANIFEST).toPath(), StandardCharsets.UTF_8));
    assertEquals("gbifID", manifest.get("key").asText());
    assertEquals("3", manifest.get("attempt").asText());
    assertEquals(
        List.of(
            "occurrence",
            "verbatim",
            "multimedia",
            "extensions/measurement_or_fact",
            "extensions/multimedia"),
        fieldNames(manifest.get("tables")));
    assertTrue(
        "files " + parquetFiles(root + "/occurrence").size(),
        parquetFiles(root + "/occurrence").size() >= 3);

    // every table: plain columns only, a descriptor, Spark's _SUCCESS, the rows the manifest gives
    // it, in files of at most recordsPerFile (2) rows
    for (String table : fieldNames(manifest.get("tables"))) {
      String dir = root + "/" + table;
      assertTrue(new File(dir, ParquetSchemas.DESCRIPTOR_FILE).exists());
      assertTrue(new File(dir, ParquetExport.SUCCESS).exists());
      for (StructField f : spark.read().parquet(dir).schema().fields()) {
        assertTrue(table + "." + f.name() + " " + f.dataType(), FlatColumns.isPlain(f.dataType()));
      }
      assertEquals(
          table, manifest.get("tables").get(table).get("rows").asLong(), allKeys(dir).size());
      for (File f : parquetFiles(dir)) {
        assertTrue(table + " " + f.getName(), keys(f.getAbsolutePath()).size() <= 2);
      }
    }
    assertEquals(9, manifest.get("tables").get("occurrence").get("rows").asLong());
    assertEquals(
        16, manifest.get("tables").get("extensions/measurement_or_fact").get("rows").asLong());

    // occurrence: camel case names, one column group per configured checklist
    Row r = spark.read().parquet(root + "/occurrence").where("gbifID = 30").first();
    assertEquals("r30", r.getAs("id"));
    assertEquals("DK", r.getAs("countryCode"));
    assertEquals(55.5, (Double) r.getAs("decimalLatitude"), 0.0001);
    assertEquals("6", r.getAs("gbif_kingdomKey"));
    assertEquals("Plantae", r.getAs("gbif_kingdom"));
    assertEquals("Abies alba", r.getAs("gbif_scientificName"));
    assertEquals("COL-Plantae", r.getAs("col_kingdom"));
    assertEquals("COL-Plantae", r.getAs("kingdom")); // the default checklist, COL
    assertEquals("CC_BY_4_0", r.getAs("license"));
    // the classification above the name, per checklist
    assertEquals("Plantae", r.getAs("gbif_higherClassification"));
    assertEquals("6", r.getAs("gbif_parentNameUsageID"));
    assertEquals("Plantae", r.getAs("gbif_parentNameUsage"));
    assertEquals("COL-Plantae", r.getAs("higherClassification"));
    StructType occurrenceSchema = spark.read().parquet(root + "/occurrence").schema();
    assertFalse(List.of(occurrenceSchema.fieldNames()).contains("v_occurrenceid"));
    assertFalse(List.of(occurrenceSchema.fieldNames()).contains("classificationdetails"));

    // verbatim: one column per term, unknown terms as JSON
    Row v = spark.read().parquet(root + "/verbatim").where("gbifID = 30").first();
    assertEquals("occ-30", v.getAs("occurrenceID"));
    assertEquals("{\"http://example.org/odd\":\"x\"}", v.getAs(ExportTerms.OTHER_TERMS));

    JsonNode descriptor =
        MAPPER.readTree(new File(root + "/verbatim", ParquetSchemas.DESCRIPTOR_FILE));
    assertEquals(DWC + "occurrenceID", descriptor.get("terms").get("occurrenceID").asText());

    // partitioned by country: 7 in DK, 1 in PT, 1 without a country
    assertEquals(
        Map.of("DK", 7, "PT", 1, "UNKNOWN", 1),
        MAPPER.convertValue(manifest.get("countries"), Map.class));
    assertTrue(manifest.get("countryCuts").asBoolean());
    String cuts = root + "/" + CountryCuts.DIRECTORY;
    String dk = cuts + "/DK/occurrence";
    // in files of at most 2 records
    assertEquals(List.of(10L, 30L, 40L, 50L, 70L, 80L, 90L), allKeys(dk));
    assertTrue(parquetFiles(dk).size() >= 4);
    for (File f : parquetFiles(dk)) {
      assertTrue(f.getName(), keys(f.getAbsolutePath()).size() <= 2);
    }
    assertEquals(List.of(20L, 20L), allKeys(cuts + "/PT/extensions/measurement_or_fact"));
    assertEquals(List.of(60L), allKeys(cuts + "/UNKNOWN/occurrence"));
    // one directory per country and table, with the same columns as the whole export
    assertEquals(1, spark.read().parquet(cuts + "/PT/verbatim").count());
    assertEquals(
        List.of(spark.read().parquet(root + "/verbatim").columns()),
        List.of(spark.read().parquet(cuts + "/PT/verbatim").columns()));
    assertFalse(new File(cuts, "_staging").exists());
    // the extension tables in their own directory, apart from the interpreted multimedia
    assertTrue(new File(root, "extensions/multimedia").isDirectory());
    assertFalse(new File(root, "ext_multimedia").exists());
    assertEquals(
        "measurement_or_fact",
        MAPPER
            .readTree(
                new File(root + "/extensions/measurement_or_fact", ParquetSchemas.DESCRIPTOR_FILE))
            .get("parquetSchema")
            .asText()
            .split(" ")[1]);

    // extensions: one row per extension row, numbered in their order
    List<Row> mof =
        spark
            .read()
            .parquet(root + "/extensions/measurement_or_fact")
            .where("gbifID = 30")
            .select("rowNumber", "measurementType", "measurementValue")
            .orderBy("rowNumber")
            .collectAsList();
    assertEquals(2, mof.size());
    assertEquals("length", mof.get(0).getString(1));
    assertEquals("30", mof.get(0).getString(2));
    assertEquals(1, mof.get(1).getInt(0));

    // interpreted multimedia
    Row m = spark.read().parquet(root + "/multimedia").where("gbifID = 30").first();
    assertEquals("StillImage", m.getAs("type"));
    assertEquals("https://example.org/30.jpg", m.getAs("identifier"));

    // a single country: counted in the manifest, but not cut
    ParquetExport.writeOccurrenceExport(
        spark, config, occurrences.filter("location.countryCode = 'DK'"), metadata, attempt);
    JsonNode single =
        MAPPER.readTree(
            Files.readString(
                new File(root, ParquetExport.MANIFEST).toPath(), StandardCharsets.UTF_8));
    assertEquals(Map.of("DK", 7), MAPPER.convertValue(single.get("countries"), Map.class));
    assertFalse(single.get("countryCuts").asBoolean());
    assertFalse(new File(root, CountryCuts.DIRECTORY).exists());

    // written again: replaced, no stale tables
    config.getTableBuildConfig().setClassifications(Map.of());
    ParquetExport.writeOccurrenceExport(
        spark, config, occurrences.filter("internalId = '10'"), metadata, attempt);
    assertEquals(1, spark.read().parquet(root + "/occurrence").count());
    assertEquals(
        List.of(10L, 10L),
        spark
            .read()
            .parquet(root + "/extensions/measurement_or_fact")
            .select("gbifID")
            .as(Encoders.LONG())
            .collectAsList());
  }

  @Test
  public void publishedSchemasMatchTheCode() throws Exception {
    check(
        ParquetExport.OCCURRENCE,
        ExportSchemas.occurrenceSchemas(spark, ExportSchemas.EXAMPLE_CLASSIFICATIONS));
    check(ParquetExport.EVENT, ExportSchemas.eventSchemas(spark));
  }

  private static void check(String export, Map<String, StructType> schemas) throws Exception {
    for (Map.Entry<String, StructType> e : schemas.entrySet()) {
      for (StructField f : e.getValue().fields()) {
        assertTrue(export + "." + e.getKey() + "." + f.name(), FlatColumns.isPlain(f.dataType()));
      }
      String resource =
          ExportSchemas.resourcePath(export, e.getKey(), ParquetSchemas.PARQUET_SCHEMA_SUFFIX);
      try (var in = ParquetExportTest.class.getClassLoader().getResourceAsStream(resource)) {
        assertTrue(resource + " is missing: run ExportSchemas", in != null);
        assertEquals(
            resource + " differs from the code: bump ParquetExport.VERSION and run ExportSchemas",
            new String(in.readAllBytes(), StandardCharsets.UTF_8),
            ParquetSchemas.toParquetMessage(ParquetExport.messageName(e.getKey()), e.getValue()));
      }
    }
  }

  /** The keys of every file of a table directory, sorted. */
  private static List<Long> allKeys(String dir) {
    List<Long> all = new ArrayList<>();
    for (File f : parquetFiles(dir)) {
      all.addAll(keys(f.getAbsolutePath()));
    }
    all.sort(Long::compare);
    return all;
  }

  /** The Parquet files of a directory, sorted by name. */
  private static List<File> parquetFiles(String dir) {
    File[] files = new File(dir).listFiles((d, n) -> n.endsWith(".parquet"));
    java.util.Arrays.sort(files);
    return List.of(files);
  }

  private static List<Long> keys(String file) {
    return spark.read().parquet(file).select("gbifID").as(Encoders.LONG()).collectAsList();
  }

  private static List<String> fieldNames(JsonNode node) {
    List<String> names = new ArrayList<>();
    node.fieldNames().forEachRemaining(names::add);
    return names;
  }

  private static Occurrence occurrence(long gbifId, boolean withExtensions) {
    String id = "r" + gbifId;
    ExtendedRecord.Builder er =
        ExtendedRecord.newBuilder()
            .setId(id)
            .setCoreTerms(
                Map.of(
                    DWC + "occurrenceID",
                    "occ-" + gbifId,
                    DWC + "scientificName",
                    "Abies alba",
                    "http://example.org/odd",
                    "x"));
    if (withExtensions) {
      er.setExtensions(
          Map.of(
              MOF,
              List.of(
                  Map.of(
                      DWC + "measurementType",
                      "length",
                      DWC + "measurementValue",
                      Long.toString(gbifId)),
                  Map.of(DWC + "measurementType", "mass")),
              MULTIMEDIA,
              List.of(Map.of("http://purl.org/dc/terms/identifier", "x.jpg"))));
    }
    return Occurrence.builder()
        .id(id)
        .internalId(Long.toString(gbifId))
        .identifier(
            IdentifierRecord.newBuilder().setId(id).setInternalId(Long.toString(gbifId)).build())
        .verbatim(er.build())
        .location(
            LocationRecord.newBuilder()
                .setId(id)
                .setCountryCode(gbifId == 20 ? "PT" : gbifId == 60 ? null : "DK")
                .setDecimalLatitude(55.5)
                .setDecimalLongitude(12.5)
                .build())
        .taxon(
            MultiTaxonRecord.newBuilder()
                .setId(id)
                .setTaxonRecords(
                    List.of(taxon(BACKBONE, "6", "Plantae"), taxon(COL, "P", "COL-Plantae")))
                .build())
        .multimedia(
            MultimediaRecord.newBuilder()
                .setId(id)
                .setMultimediaItems(
                    List.of(
                        Multimedia.newBuilder()
                            .setType("StillImage")
                            .setIdentifier("https://example.org/" + gbifId + ".jpg")
                            .build()))
                .build())
        .build();
  }

  private static TaxonRecord taxon(String checklist, String kingdomKey, String kingdom) {
    return TaxonRecord.newBuilder()
        .setDatasetKey(checklist)
        .setUsage(
            RankedNameWithAuthorship.newBuilder()
                .setKey("k1")
                .setName("Abies alba")
                .setRank("SPECIES")
                .build())
        .setClassification(
            List.of(
                RankedName.newBuilder()
                    .setKey(kingdomKey)
                    .setName(kingdom)
                    .setRank("KINGDOM")
                    .build(),
                RankedName.newBuilder()
                    .setKey("k1")
                    .setName("Abies alba")
                    .setRank("SPECIES")
                    .build()))
        .build();
  }
}
