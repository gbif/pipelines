package org.gbif.pipelines.connect;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.MixsTerm;
import org.gbif.pipelines.core.parsers.vocabulary.VocabularyService;
import org.gbif.vocabulary.lookup.InMemoryVocabularyLookup;
import org.gbif.vocabulary.lookup.PreFilters;

/**
 * The vocabularies, downloaded once by the client and sent to the executors with the functions that
 * use them. So all executors use the same versions, and none call the vocabulary server.
 */
record Vocabularies(String id, Map<String, byte[]> exports)
    implements Supplier<VocabularyService>, Serializable {

  /** By the term they are for, as in the configuration of the existing pipeline. */
  static final Map<String, String> NAMES =
      Map.of(
          DwcTerm.eventType.qualifiedName(),
          "eventType",
          DwcTerm.degreeOfEstablishment.qualifiedName(),
          "DegreeOfEstablishment",
          DwcTerm.lifeStage.qualifiedName(),
          "LifeStage",
          DwcTerm.establishmentMeans.qualifiedName(),
          "EstablishmentMeans",
          DwcTerm.pathway.qualifiedName(),
          "Pathway",
          DwcTerm.GROUP_GEOLOGICALCONTEXT,
          "GeoTime",
          DwcTerm.typeStatus.qualifiedName(),
          "TypeStatus",
          DwcTerm.sex.qualifiedName(),
          "Sex",
          DwcTerm.occurrenceStatus.qualifiedName(),
          "OccurrenceStatus",
          MixsTerm.target_gene.qualifiedName(),
          "target_gene");

  private static final Map<String, VocabularyService> LOADED = new ConcurrentHashMap<>();

  /** The latest releases, from an API such as https://api.gbif.org/v1. */
  static Vocabularies download(String api) {
    Map<String, byte[]> exports = new HashMap<>();
    NAMES.forEach((term, name) -> exports.put(term, Http.get(exportUrl(api, name))));
    return new Vocabularies(UUID.randomUUID().toString(), exports);
  }

  private static String exportUrl(String api, String name) {
    String vocabulary = api + "/vocabularies/" + name;
    if (name.equals("GeoTime") || name.equals("eventType")) {
      return vocabulary + "/export"; // the export of their release is not found
    }
    try {
      return Terms.MAPPER
          .readTree(Http.get(vocabulary + "/releases/latest"))
          .required("exportUrl")
          .asText();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** One per JVM for each download. */
  @Override
  public VocabularyService get() {
    return LOADED.computeIfAbsent(
        id,
        k -> {
          var builder = VocabularyService.builder();
          exports.forEach((term, export) -> builder.vocabularyLookup(term, lookup(term, export)));
          return builder.build();
        });
  }

  private static InMemoryVocabularyLookup lookup(String term, byte[] export) {
    var builder = InMemoryVocabularyLookup.newBuilder().from(new ByteArrayInputStream(export));
    // The same filters as in the existing pipeline
    if (term.equals(DwcTerm.lifeStage.qualifiedName())) {
      builder.withPrefilter(PreFilters.REMOVE_NUMERIC_PREFIX);
    } else if (term.equals(DwcTerm.sex.qualifiedName())) {
      builder.withPrefilter(PreFilters.REMOVE_POSITIVE_NUMERIC);
    }
    return builder.build();
  }
}
