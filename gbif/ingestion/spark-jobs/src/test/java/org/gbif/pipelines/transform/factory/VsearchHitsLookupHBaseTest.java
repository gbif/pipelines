package org.gbif.pipelines.transform.factory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.gbif.dna.core.hbase.ModulusSalt;
import org.gbif.dna.core.hbase.VsearchHitsTable;
import org.gbif.dna.lookup.LookupResponse;
import org.gbif.dna.lookup.SequenceLookup;
import org.gbif.pipelines.core.config.model.DnaConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.VsearchHitsConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Reads the vsearch hits with gbif-dna-lookup from a table laid out like the one written by
 * VsearchHitsHBaseJob, with the hbase-client of the job instead of the library's shaded one.
 */
class VsearchHitsLookupHBaseTest {

  private static final String TABLE = "test_dna_vsearch_hits";
  private static final int SALT_MODULUS = 3;
  private static final String SEQUENCE_ID = "94f677d404ce687adf9db5575b25d4d9";
  private static final String HITS =
      "[{\"hitRank\":1,\"identity\":97.4,\"ID\":\"SH0070198.10FU\",\"scientificName\":"
          + "\"Spadicoides\",\"taxonRank\":\"genus\",\"genus\":\"Spadicoides\"}]";

  private static final HBaseTestingUtility TEST_UTIL = new HBaseTestingUtility();

  private static SequenceLookup lookup;

  @BeforeAll
  static void startHBase() throws Exception {
    TEST_UTIL.getConfiguration().set("hbase.master.ipc.address", "127.0.0.1");
    TEST_UTIL.getConfiguration().set("hbase.regionserver.ipc.address", "127.0.0.1");
    TEST_UTIL.getConfiguration().set("hbase.master.hostname", "127.0.0.1");
    TEST_UTIL.getConfiguration().set("hbase.regionserver.hostname", "127.0.0.1");
    TEST_UTIL.startMiniCluster(1);

    byte[] cf = Bytes.toBytes(VsearchHitsTable.COLUMN_FAMILY);
    try (Table table = TEST_UTIL.createTable(TableName.valueOf(TABLE), cf)) {
      Put put = new Put(new ModulusSalt(SALT_MODULUS).salt(SEQUENCE_ID));
      put.addColumn(cf, Bytes.toBytes(VsearchHitsTable.HIT_COUNT), Bytes.toBytes("1"));
      put.addColumn(cf, Bytes.toBytes(VsearchHitsTable.HITS), Bytes.toBytes(HITS));
      put.addColumn(
          cf, Bytes.toBytes(VsearchHitsTable.UDB_VERSION), Bytes.toBytes("test-udb-20261202"));
      put.addColumn(cf, Bytes.toBytes(VsearchHitsTable.VSEARCH_VERSION), Bytes.toBytes("2.32.0"));
      put.addColumn(
          cf, Bytes.toBytes(VsearchHitsTable.RUN_TS), Bytes.toBytes("2026-12-09T09:59:17.086Z"));
      table.put(put);
    }

    VsearchHitsConfig hitsConfig = new VsearchHitsConfig();
    hitsConfig.setTableName(TABLE);
    hitsConfig.setSaltModulus(SALT_MODULUS);
    PipelinesConfig config = new PipelinesConfig();
    config.setDnaConfig(new DnaConfig());
    config.getDnaConfig().setVsearchHits(hitsConfig);
    // the pipelines' quorum is used when the vsearch hits one isn't set
    config.setZkConnectionString(TEST_UTIL.getZooKeeperWatcher().getQuorum());

    lookup = VsearchHitsLookupFactory.create(config);
  }

  @AfterAll
  static void stopHBase() throws Exception {
    if (lookup != null) {
      lookup.close();
    }
    TEST_UTIL.shutdownMiniCluster();
  }

  @Test
  void hitsAreFoundById() {
    List<LookupResponse> responses = lookup.service().byIds(List.of(SEQUENCE_ID, "missing"));

    assertEquals(2, responses.size());

    LookupResponse found = responses.get(0);
    assertTrue(found.found());
    assertEquals(SEQUENCE_ID, found.hits().nucleotideSequenceID());
    assertEquals(1, found.hits().hitCount());
    assertEquals("test-udb-20261202", found.hits().udbVersion());
    assertEquals("SH0070198.10FU", found.hits().hits().get(0).get("ID").asText());
    assertEquals(97.4, found.hits().hits().get(0).get("identity").asDouble());

    LookupResponse missing = responses.get(1);
    assertFalse(missing.found());
    assertNull(missing.hits());
  }
}
