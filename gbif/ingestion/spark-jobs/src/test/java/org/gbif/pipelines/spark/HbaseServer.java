package org.gbif.pipelines.spark;

import java.io.IOException;
import lombok.Getter;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.hbase.HBaseTestingUtility;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.util.Bytes;
import org.gbif.dna.core.SequenceProcessor;
import org.gbif.dna.core.hbase.ModulusSalt;
import org.gbif.dna.core.hbase.VsearchHitsTable;
import org.gbif.pipelines.keygen.config.KeygenConfig;
import org.junit.rules.ExternalResource;

@Slf4j
@Getter
public class HbaseServer extends ExternalResource {

  public static final KeygenConfig CFG =
      KeygenConfig.builder()
          .counterTable("test_occurrence_counter")
          .lookupTable("test_occurrence_lookup")
          .occurrenceTable("test_occurrence")
          .zkConnectionString(null)
          .create();

  public static final String FRAGMENT_TABLE_NAME = "fragment_table";
  private static final byte[] FF_BYTES = Bytes.toBytes("fragment");
  public static final TableName FRAGMENT_TABLE = TableName.valueOf(FRAGMENT_TABLE_NAME);

  private static final TableName LOOKUP_TABLE = TableName.valueOf(CFG.getLookupTable());
  private static final String CF_NAME = "o";
  private static final byte[] CF = Bytes.toBytes(CF_NAME);
  private static final TableName COUNTER_TABLE = TableName.valueOf(CFG.getCounterTable());
  private static final String COUNTER_CF_NAME = "o";
  private static final byte[] COUNTER_CF = Bytes.toBytes(COUNTER_CF_NAME);
  private static final TableName OCCURRENCE_TABLE = TableName.valueOf(CFG.getOccurrenceTable());

  /** The vsearch hits read by the DNA taxonomy, as written by VsearchHitsHBaseJob. */
  public static final String VSEARCH_HITS_TABLE = "test_dna_vsearch_hits";

  public static final int VSEARCH_HITS_SALT_MODULUS = 3;

  /** The sequence of the DNA test occurrences, which has vsearch hits. */
  public static final String DNA_SEQUENCE = "ACGTACGTACGTACGTACGT";

  private static final String VSEARCH_HITS =
      "[{\"hitRank\":1,\"identity\":99.2,\"ID\":\"test-hit-1\",\"scientificName\":\"Panthera"
          + " leo\",\"taxonRank\":\"species\",\"kingdom\":\"Animalia\",\"phylum\":\"Chordata\","
          + "\"class\":\"Mammalia\",\"order\":\"Carnivora\",\"family\":\"Felidae\",\"genus\":"
          + "\"Panthera\",\"species\":\"Panthera leo\"}]";

  private static final HBaseTestingUtility TEST_UTIL = new HBaseTestingUtility();

  private Connection connection = null;
  private String zkQuorum = null;

  public void truncateTable() throws IOException {
    log.info("Truncate the table");
    TEST_UTIL.truncateTable(FRAGMENT_TABLE);
  }

  @Override
  protected void before() throws Exception {
    log.info("Create hbase mini-cluster");

    TEST_UTIL.getConfiguration().set("hbase.master.ipc.address", "127.0.0.1");
    TEST_UTIL.getConfiguration().set("hbase.regionserver.ipc.address", "127.0.0.1");
    TEST_UTIL.getConfiguration().set("hbase.master.hostname", "127.0.0.1");
    TEST_UTIL.getConfiguration().set("hbase.regionserver.hostname", "127.0.0.1");

    TEST_UTIL.startMiniCluster(1);
    TEST_UTIL.createTable(FRAGMENT_TABLE, FF_BYTES);
    TEST_UTIL.createTable(LOOKUP_TABLE, CF);
    TEST_UTIL.createTable(COUNTER_TABLE, COUNTER_CF);
    TEST_UTIL.createTable(OCCURRENCE_TABLE, CF);
    createVsearchHitsTable();

    connection = ConnectionFactory.createConnection(TEST_UTIL.getConfiguration());
    zkQuorum = TEST_UTIL.getZooKeeperWatcher().getQuorum();
  }

  private static void createVsearchHitsTable() throws IOException {
    byte[] cf = Bytes.toBytes(VsearchHitsTable.COLUMN_FAMILY);
    String sequenceId =
        new SequenceProcessor().processOneSequence(DNA_SEQUENCE).nucleotideSequenceID();
    try (Table table = TEST_UTIL.createTable(TableName.valueOf(VSEARCH_HITS_TABLE), cf)) {
      Put put = new Put(new ModulusSalt(VSEARCH_HITS_SALT_MODULUS).salt(sequenceId));
      put.addColumn(cf, Bytes.toBytes(VsearchHitsTable.HIT_COUNT), Bytes.toBytes("1"));
      put.addColumn(cf, Bytes.toBytes(VsearchHitsTable.HITS), Bytes.toBytes(VSEARCH_HITS));
      put.addColumn(cf, Bytes.toBytes(VsearchHitsTable.UDB_VERSION), Bytes.toBytes("test-udb"));
      table.put(put);
    }
  }

  @SneakyThrows
  @Override
  protected void after() {
    log.info("Shut down hbase mini-cluster");
    TEST_UTIL.shutdownMiniCluster();
    if (connection != null) {
      connection.close();
    }
  }
}
