package org.gbif.pipelines.spark.records;

import static org.gbif.pipelines.spark.records.RecordsConverter.API_MAPPER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import co.elastic.clients.elasticsearch.core.search.Hit;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.JsonPath;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;
import org.gbif.api.model.event.Event;
import org.gbif.api.model.occurrence.Occurrence;
import org.gbif.api.model.occurrence.VerbatimOccurrence;
import org.gbif.api.ws.mixin.Mixins;
import org.gbif.pipelines.spark.records.RecordsConverter.ApiRecord;
import org.gbif.search.es.event.EventEsField;
import org.gbif.search.es.event.SearchHitEventConverter;
import org.gbif.search.es.occurrence.OccurrenceEsField;
import org.gbif.search.es.occurrence.SearchHitOccurrenceConverter;
import org.junit.Test;

public class RecordsConverterTest {

  private static final String DATASET_KEY = "7683cc47-cb13-4bad-9614-387c66aa8df0";
  private static final String EVENT_DATASET_KEY = "8d5fe649-f85e-43cc-a19c-2a9979a741ac";
  private static final String EVENT_INTERNAL_ID = "cbf64c0df611eae2fc0c2a3234f0eeac8f423071";

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  public void occurrenceMatchesApiConverter() throws Exception {
    String source = readResource("/records/occurrence-es-source.json");

    ApiRecord record = RecordsConverter.forOccurrences().convert(source);

    // what occurrence-ws builds today from the Elasticsearch hit, _id is the gbifId
    Hit<Map<String, Object>> hit = hit(source, "1", "all");
    SearchHitOccurrenceConverter wsConverter =
        new SearchHitOccurrenceConverter(OccurrenceEsField.buildFieldMapper(), true);

    assertEquals("01:1", record.rowKey());
    assertEquals(API_MAPPER.writeValueAsString(wsConverter.apply(hit)), record.interpretedJson());
    assertEquals(
        API_MAPPER.writeValueAsString(wsConverter.toVerbatimOccurrence(hit)),
        record.verbatimJson());
  }

  @Test
  public void eventMatchesApiConverter() throws Exception {
    String source = readResource("/records/event-es-source.json");

    ApiRecord record = RecordsConverter.forEvents().convert(source);

    // what event-ws builds today from the Elasticsearch hit, _id is the internalId
    Hit<Map<String, Object>> hit =
        hit(
            source,
            EVENT_INTERNAL_ID,
            "all",
            "index_name",
            "datasetKey",
            "count",
            "derivedMetadata.taxonomicCoverage");
    SearchHitEventConverter wsConverter =
        new SearchHitEventConverter(EventEsField.buildFieldMapper(), true);

    assertEquals(EVENT_INTERNAL_ID, record.rowKey());
    assertEquals(API_MAPPER.writeValueAsString(wsConverter.apply(hit)), record.interpretedJson());
    assertEquals(API_MAPPER.writeValueAsString(wsConverter.toVerbatim(hit)), record.verbatimJson());
  }

  /** Blackbird only changes how the API objects are read, not the JSON written */
  @Test
  public void generatedAccessorsWriteTheSameJson() throws Exception {
    ObjectMapper reflection = RecordsConverter.createApiMapper(false);

    String occurrenceSource = readResource("/records/occurrence-es-source.json");
    Hit<Map<String, Object>> occurrenceHit = hit(occurrenceSource, "1", "all");
    SearchHitOccurrenceConverter occurrences =
        new SearchHitOccurrenceConverter(OccurrenceEsField.buildFieldMapper(), true);
    ApiRecord occurrence = RecordsConverter.forOccurrences().convert(occurrenceSource);
    assertEquals(
        reflection.writeValueAsString(occurrences.apply(occurrenceHit)),
        occurrence.interpretedJson());
    assertEquals(
        reflection.writeValueAsString(occurrences.toVerbatimOccurrence(occurrenceHit)),
        occurrence.verbatimJson());

    String eventSource = readResource("/records/event-es-source.json");
    Hit<Map<String, Object>> eventHit =
        hit(
            eventSource,
            EVENT_INTERNAL_ID,
            "derivedMetadata.taxonomicCoverage",
            "all",
            "index_name",
            "datasetKey",
            "count");
    SearchHitEventConverter events =
        new SearchHitEventConverter(EventEsField.buildFieldMapper(), true);
    ApiRecord event = RecordsConverter.forEvents().convert(eventSource);
    assertEquals(reflection.writeValueAsString(events.apply(eventHit)), event.interpretedJson());
    assertEquals(reflection.writeValueAsString(events.toVerbatim(eventHit)), event.verbatimJson());
  }

  @Test
  public void recordsRoundTrip() throws Exception {
    ApiRecord occurrence =
        RecordsConverter.forOccurrences()
            .convert(readResource("/records/occurrence-es-source.json"));
    assertRoundTrip(occurrence.interpretedJson(), Occurrence.class);
    assertRoundTrip(occurrence.verbatimJson(), VerbatimOccurrence.class);

    ApiRecord event =
        RecordsConverter.forEvents().convert(readResource("/records/event-es-source.json"));
    assertRoundTrip(event.interpretedJson(), Event.class);
    assertRoundTrip(event.verbatimJson(), VerbatimOccurrence.class);
  }

  @Test
  public void occurrenceHasApiShape() throws Exception {
    ApiRecord record =
        RecordsConverter.forOccurrences()
            .convert(readResource("/records/occurrence-es-source.json"));

    String interpreted = record.interpretedJson();
    assertEquals(1, (int) JsonPath.read(interpreted, "$.key"));
    assertEquals(DATASET_KEY, JsonPath.read(interpreted, "$.datasetKey"));
    assertEquals("HUMAN_OBSERVATION", JsonPath.read(interpreted, "$.basisOfRecord"));
    assertEquals("KE", JsonPath.read(interpreted, "$.countryCode"));
    assertFalse(JsonPath.<List<?>>read(interpreted, "$.issues").isEmpty());
    assertNotNull(
        JsonPath.read(
            interpreted, "$.extensions['http://rs.tdwg.org/dwc/terms/MeasurementOrFact']"));
    // full-text field is not part of the record
    assertFalse(interpreted.contains("\"all\""));

    String verbatim = record.verbatimJson();
    assertEquals(1, (int) JsonPath.read(verbatim, "$.key"));
    assertEquals("1", JsonPath.read(verbatim, "$['http://rs.gbif.org/terms/1.0/gbifID']"));
    assertTrue(
        JsonPath.<Map<String, Object>>read(verbatim, "$.extensions")
            .containsKey("http://rs.tdwg.org/dwc/terms/MeasurementOrFact"));
  }

  @Test
  public void eventHasApiShape() throws Exception {
    ApiRecord record =
        RecordsConverter.forEvents().convert(readResource("/records/event-es-source.json"));

    assertEquals(EVENT_INTERNAL_ID, JsonPath.read(record.interpretedJson(), "$.id"));
    assertEquals(EVENT_DATASET_KEY, JsonPath.read(record.interpretedJson(), "$.datasetKey"));
    assertEquals("EVT-001", JsonPath.read(record.interpretedJson(), "$.eventID"));
    assertEquals("EVT-000", JsonPath.read(record.interpretedJson(), "$.parentEventID"));
    assertFalse(record.interpretedJson().contains("\"all\""));
    assertEquals(
        "EVT-001",
        JsonPath.read(record.verbatimJson(), "$['http://rs.tdwg.org/dwc/terms/eventID']"));
    assertEquals(
        "EVT-000",
        JsonPath.read(record.verbatimJson(), "$['http://rs.tdwg.org/dwc/terms/parentEventID']"));
  }

  @Test(expected = IllegalArgumentException.class)
  public void occurrenceWithoutKeyIsRejected() {
    RecordsConverter.forOccurrences().convert("{\"datasetKey\":\"" + DATASET_KEY + "\"}");
  }

  @Test(expected = IllegalArgumentException.class)
  public void eventWithoutKeyIsRejected() {
    RecordsConverter.forEvents().convert("{\"type\":\"event\"}");
  }

  @Test
  public void dateIdentifiedSameFormatAsApi() throws Exception {
    Occurrence occurrence = new Occurrence();
    occurrence.setDateIdentified(new Date(1_700_000_123_456L));

    ObjectMapper wsMapper = new ObjectMapper();
    Mixins.getPredefinedMixins().forEach(wsMapper::addMixIn);

    assertEquals(
        wsMapper.readTree(wsMapper.writeValueAsString(occurrence)).get("dateIdentified"),
        MAPPER.readTree(API_MAPPER.writeValueAsString(occurrence)).get("dateIdentified"));
    assertEquals(
        "\"2023-11-14T22:15:23\"",
        MAPPER
            .readTree(API_MAPPER.writeValueAsString(occurrence))
            .get("dateIdentified")
            .toString());
  }

  /** DateSerde.NoTimezoneDateJsonSerializer shares a SimpleDateFormat across threads */
  @Test
  public void dateIdentifiedThreadSafe() throws Exception {
    ExecutorService executor = Executors.newFixedThreadPool(16);
    try {
      List<Future<Boolean>> results =
          IntStream.range(0, 20_000)
              .mapToObj(
                  i ->
                      executor.submit(
                          () -> {
                            Occurrence occurrence = new Occurrence();
                            long time = 1_000_000_000_000L + i * 86_400_000L;
                            occurrence.setDateIdentified(new Date(time));
                            String expected =
                                java.time.Instant.ofEpochMilli(time).toString().substring(0, 19);
                            return API_MAPPER
                                .writeValueAsString(occurrence)
                                .contains("\"dateIdentified\":\"" + expected + "\"");
                          }))
              .toList();
      for (Future<Boolean> result : results) {
        assertTrue(result.get());
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void rowKeys() {
    assertEquals("67:1234567", RecordsTableKey.occurrenceRowKey(1234567L));
    assertEquals("02:4000002", RecordsTableKey.occurrenceRowKey(4000002L));
    assertEquals(EVENT_INTERNAL_ID, RecordsTableKey.eventRowKey(EVENT_INTERNAL_ID));
  }

  private static <T> void assertRoundTrip(String json, Class<T> type) throws Exception {
    T value = API_MAPPER.readValue(json, type);
    assertEquals(json, API_MAPPER.writeValueAsString(value));
  }

  /** Builds the hit the web services receive, with _source excludes applied */
  @SuppressWarnings("unchecked")
  private static Hit<Map<String, Object>> hit(String source, String id, String... excludes)
      throws Exception {
    Map<String, Object> map = MAPPER.readValue(source, new TypeReference<>() {});
    for (String exclude : excludes) {
      String[] path = exclude.split("\\.");
      Map<String, Object> parent = map;
      for (int i = 0; i < path.length - 1 && parent != null; i++) {
        parent = (Map<String, Object>) parent.get(path[i]);
      }
      if (parent != null) {
        parent.remove(path[path.length - 1]);
      }
    }
    return Hit.of(h -> h.index("test").id(id).source(map));
  }

  private static String readResource(String path) throws Exception {
    try (InputStream in = RecordsConverterTest.class.getResourceAsStream(path)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
