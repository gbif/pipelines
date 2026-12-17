package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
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
   * Records (occurrences or events) per range, i.e. per file of each table. Every table of an
   * export is split into the same key ranges, so file N of each table holds the same records.
   */
  private long recordsPerFile = 1_000_000L;

  /** Parquet row group size in bytes. Smaller row groups make lookups by key cheaper. */
  private long rowGroupBytes = 32L * 1024 * 1024;

  /** Parquet compression codec. */
  private String compression = "zstd";
}
