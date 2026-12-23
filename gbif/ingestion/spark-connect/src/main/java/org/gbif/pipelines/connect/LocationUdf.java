package org.gbif.pipelines.connect;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.nullif;
import static org.apache.spark.sql.functions.struct;
import static org.apache.spark.sql.functions.to_json;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.api.java.UDF1;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GbifTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.pipelines.core.interpreters.core.DefaultValuesInterpreter;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;

/** Interprets the location terms of a record: JSON of the terms in, JSON LocationRecord out. */
class LocationUdf implements UDF1<String, String> {

  /** Every term read by {@link LocationInterpreter}. LocationUdfTest fails if one is missing. */
  static final List<Term> TERMS =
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
          DwcTerm.georeferencedBy,
          DwcTerm.parentEventID);

  /** As in the existing pipeline, which leaves out empty values. */
  static final ObjectMapper MAPPER =
      new ObjectMapper().setSerializationInclusion(JsonInclude.Include.NON_EMPTY);

  private final MetadataRecord metadata;
  private final String geocodeUrl;

  LocationUdf(MetadataRecord metadata, String geocodeUrl) {
    this.metadata = metadata;
    this.geocodeUrl = geocodeUrl;
  }

  /** The input of this function: the location terms with a value, always in the same order. */
  static Column terms() {
    return to_json(
        struct(
            TERMS.stream()
                .map(Term::qualifiedName)
                .map(t -> nullif(col("coreTerms").getItem(t), lit("")).as(t))
                .toArray(Column[]::new)));
  }

  @Override
  public String call(String terms) throws Exception {
    return interpret(terms, GeocodeClient.get(geocodeUrl));
  }

  String interpret(String terms, Function<GeocodeRequest, GeocodeResponse> geocoder)
      throws Exception {
    Map<String, String> coreTerms = MAPPER.readValue(terms, new TypeReference<>() {});
    coreTerms.put("", ""); // the interpreters reject a record without any terms
    ExtendedRecord er =
        ExtendedRecord.newBuilder().setId("replaced by WithIdUdf").setCoreTerms(coreTerms).build();

    // The interpreters ask for the same coordinate several times
    Map<GeocodeRequest, GeocodeResponse> seen = new HashMap<>();
    LocationRecord location =
        LocationInterpreter.interpret(
            DefaultValuesInterpreter.interpret(er, metadata),
            metadata,
            request -> seen.computeIfAbsent(request, geocoder));
    return MAPPER.writeValueAsString(location);
  }
}
