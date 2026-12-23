package org.gbif.pipelines.connect;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.pipelines.core.converters.OccurrenceExtensionConverter;
import org.gbif.pipelines.core.interpreters.core.DefaultValuesInterpreter;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.interpreters.core.TaxonomyInterpreter;
import org.gbif.pipelines.core.utils.IdentificationUtils;
import org.gbif.pipelines.core.utils.ModelUtils;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;
import scala.Tuple5;

/**
 * Splits a verbatim record into its occurrences, and each of those into the terms that are looked
 * up or interpreted together, as JSON. Records with the same JSON have the same result.
 */
record Terms(MetadataRecord metadata)
    implements FlatMapFunction<ExtendedRecord, Tuple5<String, String, String, String, String>> {

  static final String[] COLUMNS = {"id", "parentId", "geocodeTerms", "locationTerms", "taxonTerms"};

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

  /** As in the existing pipeline, which leaves out empty values. */
  static final ObjectMapper MAPPER =
      new ObjectMapper().setSerializationInclusion(JsonInclude.Include.NON_EMPTY);

  @Override
  public Iterator<Tuple5<String, String, String, String, String>> call(ExtendedRecord verbatim)
      throws Exception {
    List<Tuple5<String, String, String, String, String>> rows = new ArrayList<>();
    for (ExtendedRecord er : OccurrenceExtensionConverter.toOccurrences(verbatim)) {
      if (!er.getCoreTerms().isEmpty()) {
        DefaultValuesInterpreter.interpret(er, metadata);
        rows.add(
            new Tuple5<>(
                er.getId(),
                ModelUtils.extractOptValue(er, DwcTerm.parentEventID).orElse(null),
                geocodeTerms(er.getCoreTerms()),
                toJson(er.getCoreTerms(), LOCATION),
                // from the identification extension if the record itself has no identification
                toJson(IdentificationUtils.getIdentificationFieldTermsSource(er), TAXON)));
      }
    }
    return rows.iterator();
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
      if (value != null && !value.isEmpty()) {
        selected.put(term.qualifiedName(), value);
      }
    }
    return MAPPER.writeValueAsString(selected);
  }

  /** A record of only these terms, for the interpreters. Its ID is set later by WithIdUdf. */
  static ExtendedRecord toRecord(String json) throws JsonProcessingException {
    Map<String, String> terms = MAPPER.readValue(json, new TypeReference<>() {});
    terms.put("", ""); // the interpreters reject a record without any terms
    return ExtendedRecord.newBuilder().setId("replaced by WithIdUdf").setCoreTerms(terms).build();
  }
}
