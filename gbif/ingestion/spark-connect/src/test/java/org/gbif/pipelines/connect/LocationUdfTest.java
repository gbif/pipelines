package org.gbif.pipelines.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse.Location;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.io.avro.MachineTag;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.junit.jupiter.api.Test;

class LocationUdfTest {

  private static final Function<GeocodeRequest, GeocodeResponse> DENMARK =
      r ->
          new GeocodeResponse(
              List.of(
                  Location.builder()
                      .type("Political")
                      .isoCountryCode2Digit("DK")
                      .distance(0d)
                      .build(),
                  Location.builder().type("Continent").id("EUROPE").distance(0d).build(),
                  Location.builder().type("GADM0").id("DNK").name("Denmark").distance(0d).build()));

  private static final MetadataRecord METADATA =
      MetadataRecord.newBuilder().setId("dataset").setDatasetPublishingCountry("SE").build();

  /** A term that is read but not listed would be silently missing from the output. */
  @Test
  void everyTermReadByTheInterpreterIsListed() {
    Set<Object> read = new HashSet<>();
    // Without coordinates every alternative is tried, and with them the geocoded fields are
    for (Map<String, String> terms :
        List.of(
            Map.of("any", "value"),
            Map.of(
                DwcTerm.decimalLatitude.qualifiedName(), "55.6",
                DwcTerm.decimalLongitude.qualifiedName(), "12.5"))) {
      Map<String, String> recording =
          new HashMap<>(terms) {
            @Override
            public String get(Object key) {
              read.add(key);
              return super.get(key);
            }
          };
      ExtendedRecord er = ExtendedRecord.newBuilder().setId("1").setCoreTerms(recording).build();
      LocationInterpreter.interpret(er, METADATA, DENMARK);
    }
    assertEquals(
        LocationUdf.TERMS.stream().map(Term::qualifiedName).collect(Collectors.toSet()), read);
  }

  @Test
  void interpretsAsTheInterpreterDoes() throws Exception {
    Map<String, String> terms =
        new HashMap<>(
            Map.of(
                DwcTerm.decimalLatitude.qualifiedName(), "55.6",
                DwcTerm.decimalLongitude.qualifiedName(), "12.5",
                DwcTerm.locality.qualifiedName(), "COPENHAGEN",
                DwcTerm.parentEventID.qualifiedName(), "parent"));
    ExtendedRecord er =
        ExtendedRecord.newBuilder().setId("1").setCoreId("1").setCoreTerms(terms).build();
    LocationRecord expected = LocationInterpreter.interpret(er, METADATA, DENMARK);

    String json =
        new LocationUdf(METADATA, null)
            .interpret(LocationUdf.MAPPER.writeValueAsString(terms), DENMARK);
    LocationRecord actual =
        LocationUdf.MAPPER.readValue(new WithIdUdf().call(json, "1"), LocationRecord.class);

    expected.setCreated(actual.getCreated());
    assertEquals(LocationUdf.MAPPER.valueToTree(expected), LocationUdf.MAPPER.valueToTree(actual));
    assertEquals("DK", actual.getCountryCode());
  }

  @Test
  void appliesTheDatasetDefaultsAndAcceptsNoTerms() throws Exception {
    MetadataRecord metadata = MetadataRecord.newBuilder().setId("dataset").build();
    metadata.setMachineTags(
        List.of(
            MachineTag.newBuilder()
                .setNamespace("default-term.gbif.org")
                .setName("country")
                .setValue("Denmark")
                .build()));
    String json = new LocationUdf(metadata, null).interpret("{}", DENMARK);
    assertEquals("DK", LocationUdf.MAPPER.readTree(json).get("countryCode").asText());
  }

  @Test
  void aGeocodingFailureIsNotHidden() {
    assertThrows(
        IllegalStateException.class,
        () ->
            new LocationUdf(METADATA, null)
                .interpret(
                    LocationUdf.MAPPER.writeValueAsString(
                        Map.of(
                            DwcTerm.decimalLatitude.qualifiedName(), "1",
                            DwcTerm.decimalLongitude.qualifiedName(), "1")),
                    r -> {
                      throw new IllegalStateException("down");
                    }));
  }
}
