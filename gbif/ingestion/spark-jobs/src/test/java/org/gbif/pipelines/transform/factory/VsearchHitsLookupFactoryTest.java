package org.gbif.pipelines.transform.factory;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.gbif.pipelines.core.config.model.DnaConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.VsearchHitsConfig;
import org.junit.jupiter.api.Test;

class VsearchHitsLookupFactoryTest {

  private static PipelinesConfig config(VsearchHitsConfig hitsConfig) {
    PipelinesConfig config = new PipelinesConfig();
    config.setDnaConfig(new DnaConfig());
    config.getDnaConfig().setVsearchHits(hitsConfig);
    return config;
  }

  private static VsearchHitsConfig hitsConfig(String table, int saltModulus, String zk) {
    VsearchHitsConfig hitsConfig = new VsearchHitsConfig();
    hitsConfig.setTableName(table);
    hitsConfig.setSaltModulus(saltModulus);
    hitsConfig.setZkConnectionString(zk);
    return hitsConfig;
  }

  private static String failure(PipelinesConfig config) {
    return assertThrows(
            IllegalStateException.class, () -> VsearchHitsLookupFactory.validate(config))
        .getMessage();
  }

  @Test
  void missingConfigFails() {
    assertTrue(failure(config(null)).contains("dnaConfig.vsearchHits.tableName"));
  }

  @Test
  void missingTableFails() {
    assertTrue(failure(config(hitsConfig(" ", 30, "zk:2181"))).contains("tableName"));
  }

  @Test
  void missingSaltModulusFails() {
    assertTrue(failure(config(hitsConfig("hits", 0, "zk:2181"))).contains("saltModulus"));
  }

  @Test
  void missingZookeeperFails() {
    assertTrue(failure(config(hitsConfig("hits", 30, null))).contains("zkConnectionString"));
  }

  @Test
  void pipelinesZookeeperIsTheDefault() {
    PipelinesConfig config = config(hitsConfig("hits", 30, null));
    config.setZkConnectionString("zk:2181");

    assertDoesNotThrow(() -> VsearchHitsLookupFactory.validate(config));
  }

  @Test
  void completeConfigIsValid() {
    assertDoesNotThrow(
        () -> VsearchHitsLookupFactory.validate(config(hitsConfig("hits", 30, "zk:2181"))));
  }
}
