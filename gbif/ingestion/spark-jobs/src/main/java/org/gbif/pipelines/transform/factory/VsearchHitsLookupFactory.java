package org.gbif.pipelines.transform.factory;

import java.io.IOException;
import java.io.UncheckedIOException;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.gbif.dna.lookup.SequenceLookup;
import org.gbif.dna.lookup.SequenceLookupService;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.VsearchHitsConfig;

/**
 * Provides the {@link SequenceLookupService} of gbif-dna-lookup, which reads the vsearch hits of
 * the sequences from HBase, as a singleton per JVM: its HBase connection is heavyweight and
 * thread-safe. The connection is closed when the JVM shuts down.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class VsearchHitsLookupFactory {

  private static final Object LOCK = new Object();

  private static SequenceLookup lookup;

  public static SequenceLookupService getService(PipelinesConfig config) {
    if (lookup == null) {
      synchronized (LOCK) {
        if (lookup == null) {
          lookup = create(config);
          Runtime.getRuntime().addShutdownHook(new Thread(VsearchHitsLookupFactory::closeLookup));
        }
      }
    }
    return lookup.service();
  }

  /** A new lookup, which the caller must close. */
  static SequenceLookup create(PipelinesConfig config) {
    validate(config);
    VsearchHitsConfig hitsConfig = config.getDnaConfig().getVsearchHits();
    try {
      return SequenceLookup.builder()
          .zookeeperQuorum(zkConnectionString(config))
          .znodeParent(hitsConfig.getHbaseZnode())
          .table(hitsConfig.getTableName())
          .saltModulus(hitsConfig.getSaltModulus())
          .build();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to connect to the vsearch hits table", e);
    }
  }

  /**
   * Checks the configuration of the vsearch hits table, so a missing setting fails on the driver
   * before running any Spark task, with a clear message.
   */
  public static void validate(PipelinesConfig config) {
    VsearchHitsConfig hitsConfig =
        config.getDnaConfig() == null ? null : config.getDnaConfig().getVsearchHits();
    if (hitsConfig == null || isBlank(hitsConfig.getTableName())) {
      throw new IllegalStateException(
          "The DNA taxonomy needs the vsearch hits table: set dnaConfig.vsearchHits.tableName"
              + " in the pipelines config");
    }
    if (hitsConfig.getSaltModulus() <= 0) {
      throw new IllegalStateException(
          "Set dnaConfig.vsearchHits.saltModulus to the salt modulus of the vsearch hits table");
    }
    if (isBlank(zkConnectionString(config))) {
      throw new IllegalStateException(
          "The vsearch hits table needs a ZooKeeper quorum: set dnaConfig.vsearchHits"
              + ".zkConnectionString or zkConnectionString in the pipelines config");
    }
  }

  private static String zkConnectionString(PipelinesConfig config) {
    String zk = config.getDnaConfig().getVsearchHits().getZkConnectionString();
    return isBlank(zk) ? config.getZkConnectionString() : zk;
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }

  private static void closeLookup() {
    try {
      lookup.close();
    } catch (IOException e) {
      log.warn("Failed to close the vsearch hits lookup", e);
    }
  }
}
