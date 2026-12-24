package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Configuration of the HBase table holding the API representation of occurrence records, used to
 * serve record details (occurrence/{key} and occurrence/{key}/verbatim) without reading
 * Elasticsearch documents.
 */
@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class RecordsTableConfig implements Serializable {

  /**
   * Writes the records to the HBase records tables when datasets are indexed and removes them when
   * datasets are deleted. Off by default; while off the API must keep reading records from the
   * index, so {@link IndexConfig#sourceEnabled} has to stay true. Datasets indexed or deleted while
   * off aren't reflected in the tables, rebuild them with FullRecordsTableBuildPipeline before
   * turning it back on.
   */
  private boolean enabled = false;

  /** HBase table holding occurrence records, keyed by salted gbifId */
  private String occurrenceTable;

  /** HBase table holding event records, keyed by internalId */
  private String eventTable;

  /**
   * Regions of a created occurrence table, one per salt by default. The keys have 100 salts, so it
   * is 1 to 100, each region taking an even share of them
   */
  private int occurrenceRegions = 100;

  /** Regions of a created event table, its keys are SHA-1 hex strings split evenly */
  private int eventRegions = 16;

  /**
   * Directory holding one manifest per dataset with the keys loaded into HBase, used to delete
   * records removed from a dataset. Must be outside the dataset/attempt directories so attempt
   * cleanup doesn't remove it.
   */
  private String manifestPath;

  /** Directory name (relative to the dataset/attempt output) used to stage HFiles */
  private String hfilePath = "records-hfile";

  /**
   * Loads with more records are written as HFiles and bulk loaded, smaller ones with Puts. The
   * occurrence keys are salted, so a bulk load of any size adds a store file per family to every
   * region: a small one adds many tiny files for compactions to merge, Puts handle it better.
   */
  private long bulkLoadIfRecordsMoreThan = 1_000_000;

  /**
   * Records per partition when writing HFiles. Each partition is sorted by an executor, spilling to
   * its local disk, so this bounds the disk a task needs whatever the size of the load
   */
  private long bulkLoadRecordsPerPartition = 500_000;

  /** Number of Delete mutations sent per batch when removing records */
  private int deleteBatchSize = 1_000;
}
