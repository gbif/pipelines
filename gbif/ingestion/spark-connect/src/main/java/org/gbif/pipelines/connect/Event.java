package org.gbif.pipelines.connect;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/** An event before the lookups. The fields after its type are JSON. */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Event {
  private String eventId;
  private String parentEventId;
  private String eventType;
  private String geocodeTerms;
  private String locationTerms;
  private String humboldtTerms;
  private String verbatim;
  private String eventCore;
  private String temporal;
  private String multimedia;
}
