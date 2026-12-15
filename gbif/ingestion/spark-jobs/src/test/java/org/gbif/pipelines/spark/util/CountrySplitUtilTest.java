package org.gbif.pipelines.spark.util;

import static org.gbif.pipelines.spark.Directories.COUNTRY_SPLITS_OCCURRENCE;
import static org.gbif.pipelines.spark.Directories.SIMPLE_OCCURRENCE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.gbif.pipelines.core.config.model.CountrySplitConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.io.avro.IdentifierRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.gbif.pipelines.spark.pojo.legacy.LegacyOccurrence;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CountrySplitUtilTest {

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private static final ObjectMapper MAPPER = MapperUtil.MAPPER_NON_EMPTY;
  private static SparkSession spark;

  @BeforeClass
  public static void setUp() {
    spark = SparkTestSession.createBuilder().appName("country-split-util").getOrCreate();
  }

  @AfterClass
  public static void tearDown() {
    if (spark != null) {
      spark.close();
    }
  }

  @Test
  public void splitsOnlyWhenConfiguredAndOverThreshold() throws Exception {
    String attempt = tmp.getRoot().getAbsolutePath() + "/dataset/1";
    writeOccurrences(attempt, occ("r1", "US"), occ("r2", "es"), occ("r3", null));
    File splits = new File(attempt, COUNTRY_SPLITS_OCCURRENCE);

    // no country split config: nothing written
    PipelinesConfig config = new PipelinesConfig();
    assertTrue(CountrySplitUtil.writeIfOverThreshold(spark, config, attempt).isEmpty());
    assertFalse(splits.exists());

    // at the threshold: not split
    CountrySplitConfig splitConfig = new CountrySplitConfig();
    splitConfig.setThreshold(3);
    config.setCountrySplitConfig(splitConfig);
    assertTrue(CountrySplitUtil.writeIfOverThreshold(spark, config, attempt).isEmpty());
    assertFalse(splits.exists());

    // over the threshold: split, and the complete simple_occurrence is kept
    splitConfig.setThreshold(2);
    assertEquals(
        Set.of("ES", "UNKNOWN", "US"),
        CountrySplitUtil.writeIfOverThreshold(spark, config, attempt));
    assertTrue(new File(splits, "US").isDirectory());
    assertEquals(3, spark.read().parquet(attempt + "/" + SIMPLE_OCCURRENCE).count());

    // no longer over the threshold: earlier splits removed
    splitConfig.setThreshold(10);
    assertTrue(CountrySplitUtil.writeIfOverThreshold(spark, config, attempt).isEmpty());
    assertFalse(splits.exists());
  }

  private static void writeOccurrences(String attempt, Occurrence... records) {
    spark
        .createDataset(new ArrayList<>(List.of(records)), Encoders.bean(Occurrence.class))
        .write()
        .mode(SaveMode.Overwrite)
        .parquet(attempt + "/" + SIMPLE_OCCURRENCE);
  }

  private static Occurrence occ(String id, String countryCode) throws Exception {
    return SimpleRecordLoader.fromLegacy(
        LegacyOccurrence.builder()
            .id(id)
            .internalId("gbif-" + id)
            .identifier(
                MAPPER.writeValueAsString(
                    IdentifierRecord.newBuilder().setId(id).setInternalId("gbif-" + id).build()))
            .location(
                MAPPER.writeValueAsString(
                    LocationRecord.newBuilder().setId(id).setCountryCode(countryCode).build()))
            .verbatim(MAPPER.writeValueAsString(Map.of("id", id)))
            .build());
  }
}
