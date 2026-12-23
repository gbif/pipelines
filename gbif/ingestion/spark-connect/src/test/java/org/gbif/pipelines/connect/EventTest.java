package org.gbif.pipelines.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.EcoTerm;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.core.utils.HashConverter;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.io.avro.event.EventHdfsRecord;
import org.gbif.pipelines.io.avro.event.ParentEventGbifId;
import org.junit.jupiter.api.Test;

class EventTest {

  private static final Vocabularies VOCABULARIES =
      new Vocabularies(
          "event",
          Vocabularies.NAMES.keySet().stream()
              .collect(Collectors.toMap(t -> t, t -> VocabulariesTest.export("Test"))));

  private static final String OCCURRENCE_ID = DwcTerm.occurrenceID.qualifiedName();
  private static final String HUMBOLDT = Extension.HUMBOLDT.getRowType();

  private static ExtendedRecord event(Map<String, List<Map<String, String>>> extensions) {
    return ExtendedRecord.newBuilder()
        .setId("1")
        .setCoreTerms(
            new HashMap<>(
                Map.of(
                    DwcTerm.eventID.qualifiedName(), "child",
                    DwcTerm.parentEventID.qualifiedName(), "parent",
                    DwcTerm.eventType.qualifiedName(), "Test")))
        .setExtensions(extensions)
        .build();
  }

  @Test
  void leavesOutTheRowsOfOccurrences() throws Exception {
    String measurements = Extension.EXTENDED_MEASUREMENT_OR_FACT.getRowType();
    Event event =
        new EventTerms(VOCABULARIES)
            .call(
                event(
                    Map.of(
                        measurements,
                        List.of(Map.of(OCCURRENCE_ID, "o"), Map.of("a", "b")),
                        Extension.DNA_DERIVED_DATA.getRowType(),
                        List.of(Map.of(OCCURRENCE_ID, "o")),
                        "http://example.org/unknown",
                        List.of(Map.of("a", "b")))));
    ExtendedRecord verbatim = Terms.MAPPER.readValue(event.getVerbatim(), ExtendedRecord.class);
    assertEquals(Map.of(measurements, List.of(Map.of("a", "b"))), verbatim.getExtensions());
    assertNull(event.getHumboldtTerms());
  }

  @Test
  void looksUpTheSameHumboldtTermsOnce() throws Exception {
    assertEquals(humboldt("event1", "Aves"), humboldt("event2", "Aves"));
    assertNotEquals(humboldt("event1", "Aves"), humboldt("event1", "Fungi"));
  }

  private static String humboldt(String eventId, String scope) throws Exception {
    Map<String, String> row = new HashMap<>();
    row.put(DwcTerm.eventID.qualifiedName(), eventId);
    row.put(EcoTerm.targetTaxonomicScope.qualifiedName(), scope);
    return new EventTerms(VOCABULARIES)
        .call(event(Map.of(HUMBOLDT, List.of(row))))
        .getHumboldtTerms();
  }

  @Test
  void keepsEmptyValuesAsTheyCanCauseAnIssue() throws Exception {
    ExtendedRecord er = event(Map.of());
    er.getCoreTerms().put(DwcTerm.continent.qualifiedName(), "");
    er.getCoreTerms().put(DwcTerm.decimalLatitude.qualifiedName(), "55.6");
    er.getCoreTerms().put(DwcTerm.decimalLongitude.qualifiedName(), "12.5");
    String location =
        new LocationUdf(
                MetadataRecord.newBuilder().setId("dataset").build(),
                Map.of(),
                r -> new GeocodeResponse(List.of()))
            .call(new EventTerms(VOCABULARIES).call(er).getLocationTerms(), null)
            .getString(0);
    assertTrue(location.contains("CONTINENT_INVALID"), location);
  }

  @Test
  void addsTheLineageToTheTable() throws Exception {
    Event event =
        new EventTerms(VOCABULARIES)
            .call(event(Map.of(HUMBOLDT, List.of(Map.of(EcoTerm.siteCount.qualifiedName(), "x")))));
    assertEquals("child", event.getEventId());
    assertEquals("parent", event.getParentEventId());
    assertEquals("Test", event.getEventType());

    String humboldt =
        new HumboldtUdf(List.of("a"), VOCABULARIES, r -> null).call(event.getHumboldtTerms());
    String lineage =
        "[{\"id\":\"top\",\"eventType\":\"A\"},{\"id\":\"parent\",\"eventType\":\"B\"}]";
    Map<String, Object> values = new LinkedHashMap<>();
    values.put("verbatim", event.getVerbatim());
    values.put("eventCore", event.getEventCore());
    values.put("temporal", event.getTemporal());
    values.put("multimedia", event.getMultimedia());
    values.put("location", null);
    values.put("humboldt", humboldt);
    values.put("lineage", lineage);
    values.put("hasCycle", true);
    StructType schema = new StructType();
    for (String column : values.keySet()) {
      schema = schema.add(column, column.equals("hasCycle") ? "boolean" : "string");
    }
    EventHdfsRecord row =
        new EventTable(MetadataRecord.newBuilder().setId("d").setDatasetKey("d").build())
            .call(new GenericRowWithSchema(values.values().toArray(), schema));
    assertEquals(
        List.of("top", "parent"),
        row.getParenteventgbifid().stream().map(ParentEventGbifId::getId).toList());
    assertEquals(HashConverter.getSha1("d", "1"), row.getGbifid());
    assertTrue(
        row.getIssue().containsAll(List.of("PARENT_EVENT_INFINITE_LINEAGE", "SITE_COUNT_INVALID")),
        row.getIssue().toString());
  }
}
