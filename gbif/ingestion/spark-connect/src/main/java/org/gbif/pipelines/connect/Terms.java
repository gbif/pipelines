package org.gbif.pipelines.connect;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.converters.OccurrenceExtensionConverter;
import org.gbif.pipelines.core.interpreters.core.BasicInterpreter;
import org.gbif.pipelines.core.interpreters.core.DefaultValuesInterpreter;
import org.gbif.pipelines.core.interpreters.core.GrscicollInterpreter;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.interpreters.core.TaxonomyInterpreter;
import org.gbif.pipelines.core.interpreters.core.TemporalInterpreter;
import org.gbif.pipelines.core.utils.IdentificationUtils;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;

/**
 * Splits a verbatim record into its occurrences. For each it interprets the basic fields, dates and
 * extensions, which need no lookup services, and selects the terms that are looked up or
 * interpreted together later. All are JSON.
 */
record Terms(MetadataRecord metadata, Vocabularies vocabularies)
    implements FlatMapFunction<ExtendedRecord, Occurrence> {

  /** Every term read by {@link LocationInterpreter}. InterpretTest fails if one is missing. */
  static final List<Term> LOCATION =
      List.of(
          DwcTerm.country,
          DwcTerm.countryCode,
          DwcTerm.decimalLatitude,
          DwcTerm.decimalLongitude,
          DwcTerm.verbatimLatitude,
          DwcTerm.verbatimLongitude,
          DwcTerm.verbatimCoordinates,
          DwcTerm.geodeticDatum,
          DwcTerm.footprintWKT,
          DwcTerm.footprintSRS,
          DwcTerm.coordinateUncertaintyInMeters,
          DwcTerm.coordinatePrecision,
          GbifTerm.publishingCountry,
          DwcTerm.continent,
          DwcTerm.waterBody,
          DwcTerm.stateProvince,
          DwcTerm.minimumElevationInMeters,
          DwcTerm.maximumElevationInMeters,
          DwcTerm.minimumDepthInMeters,
          DwcTerm.maximumDepthInMeters,
          DwcTerm.minimumDistanceAboveSurfaceInMeters,
          DwcTerm.maximumDistanceAboveSurfaceInMeters,
          DwcTerm.locality,
          DwcTerm.higherGeography,
          DwcTerm.georeferencedBy);

  /** The terms that decide which coordinates are geocoded, normally. */
  private static final List<Term> GEOCODE =
      List.of(
          DwcTerm.decimalLatitude,
          DwcTerm.decimalLongitude,
          DwcTerm.geodeticDatum,
          DwcTerm.coordinateUncertaintyInMeters,
          DwcTerm.country,
          DwcTerm.countryCode);

  /** The terms used if there are no decimal coordinates. */
  private static final List<Term> OTHER_COORDINATES =
      List.of(
          DwcTerm.verbatimLatitude,
          DwcTerm.verbatimLongitude,
          DwcTerm.verbatimCoordinates,
          DwcTerm.footprintWKT,
          DwcTerm.footprintSRS);

  /** Every term read by {@link TaxonomyInterpreter}. InterpretTest fails if one is missing. */
  static final List<Term> TAXON =
      List.of(
          DwcTerm.scientificName,
          DwcTerm.verbatimIdentification,
          DwcTerm.scientificNameAuthorship,
          DwcTerm.genericName,
          DwcTerm.specificEpithet,
          DwcTerm.infraspecificEpithet,
          DwcTerm.taxonRank,
          DwcTerm.verbatimTaxonRank,
          DwcTerm.kingdom,
          DwcTerm.phylum,
          DwcTerm.class_,
          DwcTerm.order,
          DwcTerm.superfamily,
          DwcTerm.family,
          DwcTerm.subfamily,
          DwcTerm.tribe,
          DwcTerm.subtribe,
          DwcTerm.genus,
          DwcTerm.scientificNameID,
          DwcTerm.taxonID,
          DwcTerm.taxonConceptID);

  /** The terms that identify an institution or collection. */
  private static final List<Term> COLLECTION =
      List.of(
          DwcTerm.institutionID,
          DwcTerm.institutionCode,
          DwcTerm.ownerInstitutionCode,
          DwcTerm.collectionID,
          DwcTerm.collectionCode);

  /** Every term read by {@link GrscicollInterpreter}, which only looks up specimens. */
  static final List<Term> GRSCICOLL =
      Stream.concat(COLLECTION.stream(), Stream.of(DwcTerm.basisOfRecord)).toList();

  /** With the default orderings of the existing pipeline. */
  static final TemporalInterpreter DATES =
      TemporalInterpreter.builder()
          .orderings(new PipelinesConfig().getDefaultDateFormat())
          .create();

  /** As in the existing pipeline, which leaves out empty values. */
  static final ObjectMapper MAPPER =
      new ObjectMapper().setSerializationInclusion(JsonInclude.Include.NON_EMPTY);

  /** Keeps empty values, as they can cause an issue. Only events have them. */
  static final ObjectMapper ALL_VALUES = new ObjectMapper();

  @Override
  public Iterator<Occurrence> call(ExtendedRecord verbatim) throws Exception {
    List<Occurrence> rows = new ArrayList<>();
    for (ExtendedRecord occurrence : OccurrenceExtensionConverter.toOccurrences(verbatim)) {
      if (!occurrence.getCoreTerms().isEmpty()) {
        ExtendedRecord er = clean(occurrence);
        rows.add(
            new Occurrence(
                geocodeTerms(er.getCoreTerms()),
                toJson(er.getCoreTerms(), LOCATION),
                // from the identification extension if the record itself has no identification
                toJson(IdentificationUtils.getIdentificationFieldTermsSource(er), TAXON),
                COLLECTION.stream().anyMatch(t -> hasValue(er.getCoreTerms(), t))
                    ? toJson(er.getCoreTerms(), GRSCICOLL)
                    : null,
                MAPPER.writeValueAsString(er),
                MAPPER.writeValueAsString(BasicInterpreter.interpret(er, vocabularies.get())),
                MAPPER.writeValueAsString(DATES.interpret(er)),
                MAPPER.writeValueAsString(Extensions.multimedia(er)),
                MAPPER.writeValueAsString(Extensions.dna(er, vocabularies.get()))));
      }
    }
    return rows.iterator();
  }

  /** As the existing pipeline does: empty values count as missing, and get the default value. */
  private ExtendedRecord clean(ExtendedRecord er) {
    return DefaultValuesInterpreter.interpret(
        ExtendedRecord.newBuilder()
            .setId(er.getId())
            .setCoreId(er.getId())
            .setCoreTerms(withoutEmpty(er.getCoreTerms(), Function.identity()))
            .setExtensions(Extensions.clean(er))
            .build(),
        metadata);
  }

  static Map<String, String> withoutEmpty(
      Map<String, String> values, Function<String, String> cleaner) {
    Map<String, String> cleaned = new HashMap<>();
    values.forEach(
        (term, value) -> {
          String clean = cleaner.apply(value);
          if (clean != null && !clean.isEmpty()) {
            cleaned.put(term, clean);
          }
        });
    return cleaned;
  }

  /**
   * As few terms as possible, so there are few distinct lookups. Null if there are no coordinates.
   * In the rare cases that need more than this, LocationUdf does the extra lookups itself.
   */
  static String geocodeTerms(Map<String, String> values) throws JsonProcessingException {
    if (hasValue(values, DwcTerm.decimalLatitude) && hasValue(values, DwcTerm.decimalLongitude)) {
      return toJson(values, GEOCODE);
    }
    return OTHER_COORDINATES.stream().anyMatch(t -> hasValue(values, t))
        ? toJson(values, Stream.concat(GEOCODE.stream(), OTHER_COORDINATES.stream()).toList())
        : null;
  }

  private static boolean hasValue(Map<String, String> values, Term term) {
    String value = values.get(term.qualifiedName());
    return value != null && !value.isBlank();
  }

  /** The given terms that have a value, always in the same order. */
  static String toJson(Map<String, String> values, List<Term> terms)
      throws JsonProcessingException {
    Map<String, String> selected = new LinkedHashMap<>();
    for (Term term : terms) {
      String value = values.get(term.qualifiedName());
      if (value != null) {
        selected.put(term.qualifiedName(), value);
      }
    }
    return ALL_VALUES.writeValueAsString(selected);
  }

  /** A record of only these terms, for the interpreters. They need an ID, but it is not used. */
  static ExtendedRecord toRecord(String json) throws JsonProcessingException {
    Map<String, String> terms = MAPPER.readValue(json, new TypeReference<>() {});
    terms.put("", ""); // the interpreters reject a record without any terms
    return ExtendedRecord.newBuilder().setId("shared").setCoreTerms(terms).build();
  }
}
