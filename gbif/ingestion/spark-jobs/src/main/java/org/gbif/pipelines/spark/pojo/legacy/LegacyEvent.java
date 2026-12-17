package org.gbif.pipelines.spark.pojo.legacy;

import java.util.List;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * The pre-typed shape of {@code simple_event} (and its {@code _with_inherited} and {@code
 * _with_derived} steps), where each transform output was stored as a JSON string. Only used to read
 * Parquet written by earlier pipelines versions; see {@link
 * org.gbif.pipelines.spark.util.SimpleRecordLoader}. Remove once no retained attempt uses it.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LegacyEvent {
  String id;
  List<String> lineage;
  String internalId;
  String verbatim;
  String identifier;
  String location;
  String temporal;
  String multimedia;
  String audubon;
  String image;
  String eventCore;
  String measurementOrFact;
  String humboldt;
  String locationInherited;
  String temporalInherited;
  String eventInherited;
  String derivedMetadata;
}
