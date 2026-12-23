package org.gbif.pipelines.connect;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/** An occurrence before the lookups. All fields are JSON. */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Occurrence {
  private String geocodeTerms;
  private String locationTerms;
  private String taxonTerms;
  private String grscicollTerms;
  private String verbatim;
  private String basic;
  private String temporal;
  private String multimedia;
  private String dnaDerivedData;
}
