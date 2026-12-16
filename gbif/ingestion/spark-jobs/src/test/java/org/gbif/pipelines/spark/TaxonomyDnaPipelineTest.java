package org.gbif.pipelines.spark;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.function.BiConsumer;
import org.apache.spark.util.LongAccumulator;
import org.gbif.dna.lookup.LookupResponse;
import org.gbif.dna.lookup.SequenceHits;
import org.gbif.dna.lookup.SequenceLookupService;
import org.gbif.pipelines.core.config.model.DnaConfig;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.config.model.VsearchHitsConfig;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.core.pojo.DnaClassification;
import org.gbif.pipelines.io.avro.TaxonRecord;
import org.gbif.pipelines.spark.dna.DnaClassifier;
import org.gbif.pipelines.spark.dna.DnaOccurrence;
import org.gbif.pipelines.spark.dna.JsScriptDnaClassifier;
import org.gbif.pipelines.spark.pojo.Occurrence;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class TaxonomyDnaPipelineTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String SEQUENCE_ID = "94f677d404ce687adf9db5575b25d4d9";

  private static final String DNA_DERIVED_DATA =
      "{\"dnaDerivedDataItems\": [{\"sequence\": \"ACGTACGTACGTACGTACGT\", \"nucleotideSequenceID\": \""
          + SEQUENCE_ID
          + "\"}]}";

  private static final String HIT =
      "{\"hitRank\": 1, \"identity\": 97.4, \"ID\": \"SH0070198.10FU\", \"scientificName\":"
          + " \"Spadicoides\", \"taxonRank\": \"genus\", \"genus\": \"Spadicoides\"}";

  private static DnaClassifier classifier;

  @BeforeAll
  static void createClassifier() {
    classifier = DnaClassifier.create();
  }

  @AfterAll
  static void closeClassifier() {
    classifier.close();
  }

  @Test
  void noDnaOccurrenceWithoutDnaDerivedData() {
    assertNull(TaxonomyDnaPipeline.toDnaOccurrence(Occurrence.builder().id("1").build()));
  }

  @Test
  void dnaOccurrenceWithoutLocation() {
    DnaOccurrence occurrence =
        TaxonomyDnaPipeline.toDnaOccurrence(
            Occurrence.builder().id("1").dnaDerivedData(DNA_DERIVED_DATA).build());

    assertEquals("1", occurrence.getGbifID());
    assertEquals(1, occurrence.getNucleotideSequence().size());
    assertEquals(SEQUENCE_ID, occurrence.getNucleotideSequence().get(0).getNucleotideSequenceID());
    assertNull(occurrence.getDecimalLatitude());
  }

  /** The hits are stored by nucleotideSequenceID: a sequence without it can't be looked up. */
  @Test
  void sequencesWithoutIdOrInvalidAreSkipped() {
    String dna =
        "{\"dnaDerivedDataItems\": [{\"sequence\": \"ACGT\"},"
            + " {\"sequence\": \"ACGT\", \"nucleotideSequenceID\": \"x\", \"invalid\": true}]}";

    assertNull(
        TaxonomyDnaPipeline.toDnaOccurrence(
            Occurrence.builder().id("1").dnaDerivedData(dna).build()));
  }

  /** A missing vsearch hits table fails on the driver with a clear message, not in a task. */
  @Test
  void missingVsearchHitsTableFailsFast() {
    PipelinesConfig config = new PipelinesConfig();
    config.setDnaConfig(new DnaConfig());

    IllegalStateException ex =
        assertThrows(
            IllegalStateException.class, () -> TaxonomyDnaPipeline.validateDnaConfig(config));
    assertTrue(ex.getMessage().contains("dnaConfig.vsearchHits.tableName"));
  }

  @Test
  void configuredVsearchHitsTableIsValid() {
    PipelinesConfig config = new PipelinesConfig();
    config.setDnaConfig(new DnaConfig());
    VsearchHitsConfig hitsConfig = new VsearchHitsConfig();
    hitsConfig.setTableName("hits");
    hitsConfig.setSaltModulus(30);
    hitsConfig.setZkConnectionString("zk:2181");
    config.getDnaConfig().setVsearchHits(hitsConfig);

    assertDoesNotThrow(() -> TaxonomyDnaPipeline.validateDnaConfig(config));
  }

  @Test
  void defaultTaxonomyWhenNoDnaChecklistsConfigured() {
    PipelinesConfig config = new PipelinesConfig();
    config.setDnaConfig(new DnaConfig());

    assertEquals(
        List.of(OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY),
        TaxonomyDnaPipeline.getDnaChecklistKeys(config));
  }

  @Test
  void configuredDnaChecklists() {
    PipelinesConfig config = new PipelinesConfig();
    config.setDnaConfig(new DnaConfig());
    config.getDnaConfig().setChecklistKeys(List.of("checklist-a", "checklist-b"));

    assertEquals(
        List.of("checklist-a", "checklist-b"), TaxonomyDnaPipeline.getDnaChecklistKeys(config));
  }

  private static final List<BiConsumer<DnaClassification, TaxonRecord>> INTERPRETERS =
      List.of(
          (classification, tr) -> tr.setDatasetKey(OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY));

  private static List<Occurrence> occurrences() {
    return List.of(
        Occurrence.builder().id("1").dnaDerivedData(DNA_DERIVED_DATA).build(),
        // no sequences: not looked up
        Occurrence.builder().id("2").build());
  }

  private static LookupResponse found(String hitsJson) throws Exception {
    JsonNode hits = MAPPER.readTree(hitsJson);
    return new LookupResponse(
        SEQUENCE_ID,
        true,
        null,
        new SequenceHits(SEQUENCE_ID, hits.size(), "udb", "2.32.0", "2026-12-09", hits));
  }

  private static SequenceLookupService lookupReturning(LookupResponse response) {
    SequenceLookupService lookup = mock(SequenceLookupService.class);
    when(lookup.byIds(any())).thenReturn(List.of(response));
    return lookup;
  }

  /** The accumulators of a run: classified, failed, missing, no classification. */
  private record Counters(
      LongAccumulator classified,
      LongAccumulator failed,
      LongAccumulator missing,
      LongAccumulator noClassification) {

    Counters() {
      this(
          new LongAccumulator(),
          new LongAccumulator(),
          new LongAccumulator(),
          new LongAccumulator());
    }
  }

  private static List<Occurrence> interpret(
      List<Occurrence> occurrences,
      SequenceLookupService lookup,
      DnaClassifier classifier,
      Counters counters) {
    return TaxonomyDnaPipeline.interpretOccurrenceDnaTaxon(
        occurrences,
        lookup,
        classifier,
        INTERPRETERS,
        "dataset",
        counters.classified(),
        counters.failed(),
        counters.missing(),
        counters.noClassification());
  }

  @Test
  void occurrencesAreClassifiedFromTheirHits() throws Exception {
    Counters counters = new Counters();

    List<Occurrence> occurrences =
        interpret(occurrences(), lookupReturning(found("[" + HIT + "]")), classifier, counters);

    JsonNode dnaTaxon = MAPPER.readTree(occurrences.get(0).getDnaTaxon());
    assertEquals(
        "Best vsearch hit SH0070198.10FU with 97.4% identity", dnaTaxon.path("remarks").asText());
    // the DNA taxon is identified by the occurrence
    assertEquals("1", dnaTaxon.path("id").asText());
    assertEquals("1", dnaTaxon.path("taxonRecords").get(0).path("id").asText());
    assertNull(occurrences.get(1).getDnaTaxon());
    assertEquals(1L, counters.classified().value().longValue());
    assertEquals(0L, counters.failed().value().longValue());
    assertEquals(0L, counters.missing().value().longValue());
    assertEquals(0L, counters.noClassification().value().longValue());
  }

  @Test
  void noLookupWithoutSequences() {
    SequenceLookupService lookup = mock(SequenceLookupService.class);

    interpret(List.of(Occurrence.builder().id("2").build()), lookup, classifier, new Counters());

    verify(lookup, never()).byIds(any());
  }

  /** Found with no usable hit: classified without a classification, with the default remarks. */
  @Test
  void noClassificationGetsTheDefaultRemarks() throws Exception {
    Counters counters = new Counters();

    List<Occurrence> occurrences =
        interpret(occurrences(), lookupReturning(found("[]")), classifier, counters);

    assertEquals(
        TaxonomyDnaPipeline.NO_CLASSIFICATION_REMARKS,
        MAPPER.readTree(occurrences.get(0).getDnaTaxon()).path("remarks").asText());
    assertEquals(1L, counters.classified().value().longValue());
    assertEquals(1L, counters.noClassification().value().longValue());
  }

  /** None of the sequences in the vsearch hits table: not searched yet, counted as missing. */
  @Test
  void occurrenceWithoutHitsIsCountedAsMissing() {
    Counters counters = new Counters();

    List<Occurrence> occurrences =
        interpret(
            occurrences(),
            lookupReturning(new LookupResponse(SEQUENCE_ID, false, null, null)),
            classifier,
            counters);

    assertNull(occurrences.get(0).getDnaTaxon());
    assertEquals(0L, counters.classified().value().longValue());
    assertEquals(0L, counters.failed().value().longValue());
    assertEquals(1L, counters.missing().value().longValue());
  }

  /** The DNA classification is an enrichment: if the lookup fails, the occurrences are kept. */
  @Test
  void failedLookupKeepsOccurrencesWithoutDnaTaxon() {
    SequenceLookupService lookup = mock(SequenceLookupService.class);
    when(lookup.byIds(any()))
        .thenThrow(new UncheckedIOException(new java.io.IOException("HBase down")));
    Counters counters = new Counters();

    List<Occurrence> occurrences = interpret(occurrences(), lookup, classifier, counters);

    assertEquals(2, occurrences.size());
    assertNull(occurrences.get(0).getDnaTaxon());
    assertNull(occurrences.get(1).getDnaTaxon());
    assertEquals(0L, counters.classified().value().longValue());
    assertEquals(1L, counters.failed().value().longValue());
  }

  @Test
  void failedClassifierCountsTheOccurrenceAsFailed() throws Exception {
    Counters counters = new Counters();

    try (DnaClassifier failing =
        JsScriptDnaClassifier.fromSource(
            "function classify() { throw new Error('boom'); }", "failing.js")) {
      List<Occurrence> occurrences =
          interpret(occurrences(), lookupReturning(found("[" + HIT + "]")), failing, counters);

      assertNull(occurrences.get(0).getDnaTaxon());
    }
    assertEquals(0L, counters.classified().value().longValue());
    assertEquals(1L, counters.failed().value().longValue());
  }

  private static final String PREVIOUS_DNA_TAXON = "{\"id\": \"previous run\"}";

  /** Occurrences classified by a previous run, as in a DNA_TAXONOMY rerun. */
  private static List<Occurrence> previouslyClassifiedOccurrences() {
    return List.of(
        Occurrence.builder()
            .id("1")
            .dnaDerivedData(DNA_DERIVED_DATA)
            .dnaTaxon(PREVIOUS_DNA_TAXON)
            .build(),
        // no sequences now: not looked up
        Occurrence.builder().id("2").dnaTaxon(PREVIOUS_DNA_TAXON).build());
  }

  @Test
  void rerunReplacesThePreviousDnaTaxon() throws Exception {
    List<Occurrence> occurrences =
        interpret(
            previouslyClassifiedOccurrences(),
            lookupReturning(found("[" + HIT + "]")),
            classifier,
            new Counters());

    assertNotNull(occurrences.get(0).getDnaTaxon());
    assertNotEquals(PREVIOUS_DNA_TAXON, occurrences.get(0).getDnaTaxon());
    assertNull(occurrences.get(1).getDnaTaxon());
  }

  @Test
  void rerunWithoutHitsClearsThePreviousDnaTaxon() {
    List<Occurrence> occurrences =
        interpret(
            previouslyClassifiedOccurrences(),
            lookupReturning(new LookupResponse(SEQUENCE_ID, false, null, null)),
            classifier,
            new Counters());

    assertNull(occurrences.get(0).getDnaTaxon());
    assertNull(occurrences.get(1).getDnaTaxon());
  }

  @Test
  void failedRerunClearsThePreviousDnaTaxon() {
    SequenceLookupService lookup = mock(SequenceLookupService.class);
    when(lookup.byIds(any()))
        .thenThrow(new UncheckedIOException(new java.io.IOException("HBase down")));

    List<Occurrence> occurrences =
        interpret(previouslyClassifiedOccurrences(), lookup, classifier, new Counters());

    assertNull(occurrences.get(0).getDnaTaxon());
    assertNull(occurrences.get(1).getDnaTaxon());
  }
}
