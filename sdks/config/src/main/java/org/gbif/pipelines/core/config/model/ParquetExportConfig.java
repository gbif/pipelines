package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Configuration of the flat Parquet export ({@code parquet_export} for occurrences, {@code
 * event_parquet_export} for events) written after the JSON and HDFS outputs.
 */
@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class ParquetExportConfig implements Serializable {

  private static final long serialVersionUID = 6620361720349561730L;

  /** Write the export. On by default. */
  private boolean enabled = true;

  /**
   * Records (occurrences or events) per file. Each table is cut into this many files' worth of key
   * ranges on its own, so a table of several rows per record has larger files. In the country cuts,
   * the most rows per file.
   */
  private long recordsPerFile = 1_000_000L;

  /** Parquet row group size in bytes. Smaller row groups make lookups by key cheaper. */
  private long rowGroupBytes = 32L * 1024 * 1024;

  /** Parquet compression codec. */
  private String compression = "zstd";

  /**
   * An occurrence export of more records than this is also cut by country, into {@code
   * parquet_export/country/<table>/export_country=<countryCode>/}, so a reader interested in one
   * country reads only its records. 0 or less: never.
   */
  private long countrySplitThreshold = 10_000_000L;

  /**
   * Columns given a Parquet bloom filter, in every table that has them: a column matches when its
   * name is the entry, or ends with {@code _<entry>} (e.g. {@code gbif_taxonKey} for {@code
   * taxonKey}). Only columns of plain values (not lists) get one.
   */
  private List<String> bloomFilterColumns =
      new ArrayList<>(List.of("taxonKey", "speciesKey", "countryCode"));
}
