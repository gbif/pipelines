package org.gbif.pipelines.connect;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.spark.api.java.function.MapFunction;
import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.EcoTerm;
import org.gbif.pipelines.core.interpreters.core.EventCoreInterpreter;
import org.gbif.pipelines.core.utils.ModelUtils;
import org.gbif.pipelines.io.avro.EventCoreRecord;
import org.gbif.pipelines.io.avro.ExtendedRecord;

/**
 * Interprets the fields of an event that need no lookup services, and selects the terms that do.
 * Unlike for occurrences, the existing pipeline applies no default values and cleans no values.
 */
record EventTerms(Vocabularies vocabularies) implements MapFunction<ExtendedRecord, Event> {

  /** In an event dataset, their rows with an occurrence ID belong to the occurrence. */
  private static final List<String> SHARED_WITH_OCCURRENCES =
      List.of(
          Extension.EXTENDED_MEASUREMENT_OR_FACT.getRowType(),
          Extension.DNA_DERIVED_DATA.getRowType());

  private static final String HUMBOLDT_TERMS = EcoTerm.siteCount.namespace().toString();

  @Override
  public Event call(ExtendedRecord verbatim) throws Exception {
    ExtendedRecord er =
        ExtendedRecord.newBuilder()
            .setId(verbatim.getId())
            .setCoreId(verbatim.getId())
            .setCoreTerms(verbatim.getCoreTerms())
            .setExtensions(extensions(verbatim))
            .build();
    EventCoreRecord eventCore = EventCoreInterpreter.interpret(er, vocabularies.get());
    return new Event(
        ModelUtils.extractValue(er, DwcTerm.eventID),
        ModelUtils.extractValue(er, DwcTerm.parentEventID),
        eventCore.getEventType().getConcept(),
        Terms.geocodeTerms(er.getCoreTerms()),
        Terms.toJson(er.getCoreTerms(), Terms.LOCATION),
        humboldtTerms(er),
        Terms.MAPPER.writeValueAsString(er),
        Terms.MAPPER.writeValueAsString(eventCore),
        Terms.MAPPER.writeValueAsString(Terms.DATES.interpret(er)),
        Terms.MAPPER.writeValueAsString(Extensions.multimedia(er)));
  }

  private static Map<String, List<Map<String, String>>> extensions(ExtendedRecord er) {
    Map<String, List<Map<String, String>>> kept = new HashMap<>();
    er.getExtensions()
        .forEach(
            (rowType, rows) -> {
              if (SHARED_WITH_OCCURRENCES.contains(rowType)) {
                rows =
                    rows.stream()
                        .filter(r -> !r.containsKey(DwcTerm.occurrenceID.qualifiedName()))
                        .toList();
              }
              if (Extensions.KEPT.contains(rowType) && !rows.isEmpty()) {
                kept.put(rowType, rows);
              }
            });
    return kept;
  }

  /** Without the event ID and other terms that are not interpreted, so more events share them. */
  private static String humboldtTerms(ExtendedRecord er) throws Exception {
    List<Map<String, String>> rows = er.getExtensions().get(Extension.HUMBOLDT.getRowType());
    if (rows == null) {
      return null;
    }
    List<Map<String, String>> selected = rows.stream().map(EventTerms::humboldtTerms).toList();
    return Terms.ALL_VALUES.writeValueAsString(selected);
  }

  private static Map<String, String> humboldtTerms(Map<String, String> row) {
    Map<String, String> terms = new TreeMap<>(row);
    terms.keySet().removeIf(t -> !t.startsWith(HUMBOLDT_TERMS));
    return terms;
  }
}
