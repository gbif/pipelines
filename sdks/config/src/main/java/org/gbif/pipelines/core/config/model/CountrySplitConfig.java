package org.gbif.pipelines.core.config.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Configuration for writing {@code simple_occurrence} split by country for large datasets. Splits
 * are only written when this configuration is present.
 */
@Data
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class CountrySplitConfig implements Serializable {

  private static final long serialVersionUID = 2317598433012876541L;

  /** Datasets with more records than this are also written split by country */
  private long threshold = 10_000_000L;

  /** Country split directory for records without a country code */
  private String unknownCountryDir = "UNKNOWN";
}
