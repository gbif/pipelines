package org.gbif.pipelines.connect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.types.StructType;
import org.gbif.api.vocabulary.Extension;
import org.gbif.dwc.terms.AcTerm;
import org.gbif.dwc.terms.DcTerm;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.dwc.terms.GbifDnaTerm;
import org.gbif.dwc.terms.MixsTerm;
import org.gbif.dwc.terms.Term;
import org.gbif.pipelines.core.interpreters.core.GrscicollInterpreter;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.interpreters.core.MultiTaxonomyInterpreter;
import org.gbif.pipelines.core.parsers.grscicoll.GrscicollLookupRequest;
import org.gbif.pipelines.core.parsers.grscicoll.GrscicollLookupResponse;
import org.gbif.pipelines.core.parsers.grscicoll.GrscicollLookupResponse.Match;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse.Location;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchRequest;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse.Diagnostics;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse.MatchType;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse.RankedName;
import org.gbif.pipelines.core.parsers.taxonomy.NameUsageMatchResponse.Usage;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.io.avro.MachineTag;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.io.avro.OccurrenceHdfsRecord;
import org.gbif.pipelines.io.avro.grscicoll.GrscicollRecord;
import org.junit.jupiter.api.Test;

class InterpretTest {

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

  /** Matches everything, with a name that shows the whole request. */
  private static final Function<NameUsageMatchRequest, NameUsageMatchResponse> ECHO =
      r ->
          NameUsageMatchResponse.builder()
              .withUsage(Usage.builder().withKey("1").withName(r.toString()).build())
              .withClassification(List.of(RankedName.builder().withKey("1").build()))
              .withDiagnostics(Diagnostics.builder().withMatchType(MatchType.EXACT).build())
              .build();

  private static final Vocabularies VOCABULARIES =
      new Vocabularies(
          "interpret",
          Vocabularies.NAMES.keySet().stream()
              .collect(Collectors.toMap(t -> t, t -> VocabulariesTest.export("Test"))));
  private static final Map<String, String> COUNTRY_CHECKLISTS = Map.of("DK", "danish");
  private static final MetadataRecord METADATA =
      MetadataRecord.newBuilder().setId("dataset").setDatasetPublishingCountry("SE").build();

  private static ExtendedRecord record(Map<String, String> terms) {
    return ExtendedRecord.newBuilder()
        .setId("1")
        .setCoreId("1")
        .setCoreRowType(DwcTerm.Occurrence.qualifiedName())
        .setCoreTerms(new HashMap<>(terms))
        .build();
  }

  private static Occurrence split(ExtendedRecord er, MetadataRecord metadata) throws Exception {
    return new Terms(metadata, VOCABULARIES).call(er).next();
  }

  private static Row location(String terms) throws Exception {
    return new LocationUdf(METADATA, COUNTRY_CHECKLISTS, DENMARK).call(terms, null);
  }

  /** A term that is read but not listed would be silently missing from the output. */
  @Test
  void everyLocationTermReadIsListed() {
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
      MultiTaxonomyInterpreter.countryChecklistKey(er, DENMARK, COUNTRY_CHECKLISTS);
    }
    Set<Object> expected =
        Terms.LOCATION.stream().map(Term::qualifiedName).collect(Collectors.toSet());
    expected.add(DwcTerm.parentEventID.qualifiedName()); // only for an ID that is not used
    assertEquals(expected, read);
  }

  /** With a different value in every term, the results are the same only if all are used. */
  @Test
  void interpretsAsTheInterpretersDo() throws Exception {
    Map<String, String> terms = new HashMap<>();
    for (DwcTerm term : DwcTerm.values()) {
      terms.put(term.qualifiedName(), " a " + term.simpleName() + " ");
    }
    terms.put(DwcTerm.decimalLatitude.qualifiedName(), "55.6");
    terms.put(DwcTerm.decimalLongitude.qualifiedName(), "12.5");
    Map<String, String> withoutName = new HashMap<>(terms);
    withoutName.remove(DwcTerm.scientificName.qualifiedName());

    // The identification can also come from the extension
    ExtendedRecord extension =
        record(Map.of(DwcTerm.decimalLatitude.qualifiedName(), "55.6", "x", "y"));
    Map<String, String> clean = new HashMap<>(terms);
    clean.replaceAll((k, v) -> v.trim());
    extension.setExtensions(Map.of(DwcTerm.Identification.qualifiedName(), List.of(clean)));

    for (ExtendedRecord er : List.of(record(terms), record(withoutName), extension)) {
      LocationRecord expectedLocation = LocationInterpreter.interpret(er, METADATA, DENMARK);
      MultiTaxonRecord expectedTaxon = MultiTaxonRecord.newBuilder().setCoreId("1").build();
      MultiTaxonomyInterpreter.interpretMultiTaxonomy(
              ECHO, DENMARK, List.of("a", "b"), COUNTRY_CHECKLISTS)
          .accept(er, expectedTaxon);

      var split = split(er, METADATA);
      Row location = location(split.getLocationTerms());
      String taxon =
          new TaxonomyUdf(List.of("a", "b"), ECHO)
              .call(split.getTaxonTerms(), location.getString(1));

      assertSame(expectedLocation, location.getString(0));
      assertSame(expectedTaxon, taxon);
    }
  }

  /** Apart from the IDs, which are not in the table. */
  private static void assertSame(Object expected, String actual) throws Exception {
    assertSame(Terms.MAPPER.readTree(Terms.MAPPER.writeValueAsString(expected)), actual);
  }

  @Test
  void addsTheChecklistOfTheCountry() throws Exception {
    Row denmark = location("{\"" + DwcTerm.country.qualifiedName() + "\":\"Denmark\"}");
    assertEquals("danish", denmark.getString(1));
    assertNull(location("{\"" + DwcTerm.country.qualifiedName() + "\":\"Sweden\"}").get(1));

    List<String> matched = new ArrayList<>();
    new TaxonomyUdf(
            List.of("a"),
            r -> {
              matched.add(r.getChecklistKey());
              return null;
            })
        .call("{}", "danish");
    assertEquals(List.of("a", "danish"), matched);
  }

  @Test
  void appliesTheDatasetDefaultsOnlyToMissingTerms() throws Exception {
    MetadataRecord metadata = MetadataRecord.newBuilder().setId("dataset").build();
    metadata.setMachineTags(
        List.of(
            MachineTag.newBuilder()
                .setNamespace("default-term.gbif.org")
                .setName("country")
                .setValue("Denmark")
                .build()));
    String country = DwcTerm.country.qualifiedName();
    assertEquals(
        "{\"" + country + "\":\"Denmark\"}",
        split(record(Map.of("x", "y")), metadata).getLocationTerms());
    assertEquals(
        "{\"" + country + "\":\"Denmark\"}",
        split(record(Map.of(country, "")), metadata).getLocationTerms());
    assertFalse(new Terms(metadata, VOCABULARIES).call(record(Map.of())).hasNext());
  }

  /** Everything the interpretation needs must be in the distinct lookups, or it is not scalable. */
  @Test
  void interpretingNeedsNoMoreGeocodes() throws Exception {
    String lat = DwcTerm.decimalLatitude.qualifiedName();
    String lng = DwcTerm.decimalLongitude.qualifiedName();
    for (Map<String, String> terms :
        List.of(
            Map.of(lat, "55.6", lng, "12.5"),
            // not in that country, so other coordinates are tried
            Map.of(lat, "55.6", lng, "12.5", DwcTerm.country.qualifiedName(), "Brazil"),
            Map.of(lat, "55.6", lng, "12.5", DwcTerm.geodeticDatum.qualifiedName(), "ED50"),
            Map.of(
                lat,
                "55.6",
                lng,
                "12.5",
                DwcTerm.coordinateUncertaintyInMeters.qualifiedName(),
                "100"),
            Map.of(DwcTerm.verbatimCoordinates.qualifiedName(), "55.6, 12.5"),
            Map.of(DwcTerm.footprintWKT.qualifiedName(), "POINT (12.5 55.6)"),
            Map.of(DwcTerm.country.qualifiedName(), "Denmark"))) {
      Map<String, String> all = new HashMap<>(terms);
      all.put(DwcTerm.locality.qualifiedName(), "somewhere");
      var split = split(record(all), METADATA);
      assertFalse(String.valueOf(split.getGeocodeTerms()).contains("somewhere"));
      String geocodes =
          split.getGeocodeTerms() == null
              ? null
              : new GeocodeUdf(METADATA, COUNTRY_CHECKLISTS, DENMARK).call(split.getGeocodeTerms());

      Row expected = location(split.getLocationTerms());
      Row actual =
          new LocationUdf(METADATA, COUNTRY_CHECKLISTS, r -> fail())
              .call(split.getLocationTerms(), geocodes);
      assertSame(Terms.MAPPER.readTree(expected.getString(0)), actual.getString(0));
      assertEquals(expected.get(1), actual.get(1));
    }
  }

  private static void assertSame(JsonNode expected, String actual) throws Exception {
    JsonNode a = Terms.MAPPER.readTree(actual);
    for (JsonNode n : List.of(expected, a)) {
      ObjectNode record = (ObjectNode) n;
      record.remove(List.of("created", "id", "coreId", "parentId"));
      record.path("taxonRecords").forEach(t -> ((ObjectNode) t).remove("id"));
    }
    assertEquals(expected, a);
  }

  @Test
  void matchesTheCollectionsOfSpecimens() throws Exception {
    Map<String, String> terms = new HashMap<>();
    Terms.GRSCICOLL.forEach(t -> terms.put(t.qualifiedName(), " a " + t.simpleName() + " "));
    terms.put(DwcTerm.basisOfRecord.qualifiedName(), "PreservedSpecimen");

    List<GrscicollLookupRequest> requests = new ArrayList<>();
    Function<GrscicollLookupRequest, GrscicollLookupResponse> lookup =
        r -> {
          requests.add(r);
          Match none = new Match();
          none.setMatchType(GrscicollLookupResponse.MatchType.NONE);
          GrscicollLookupResponse response = new GrscicollLookupResponse();
          response.setInstitutionMatch(none);
          return response;
        };
    GrscicollInterpreter.grscicollInterpreter(lookup, METADATA)
        .accept(record(terms), GrscicollRecord.newBuilder().build());
    GrscicollUdf udf = new GrscicollUdf(METADATA, lookup);
    String result = udf.call(split(record(terms), METADATA).getGrscicollTerms());
    assertEquals(2, requests.size());
    assertEquals(requests.get(0), requests.get(1));
    assertEquals(
        "[\"INSTITUTION_MATCH_NONE\"]",
        Terms.MAPPER.readTree(result).at("/issues/issueList").toString());

    terms.put(DwcTerm.basisOfRecord.qualifiedName(), "HumanObservation");
    udf.call(split(record(terms), METADATA).getGrscicollTerms());
    assertEquals(2, requests.size());
    assertNull(split(record(Map.of("x", "y")), METADATA).getGrscicollTerms());
  }

  @Test
  void interpretsTheExtensions() throws Exception {
    ExtendedRecord er = record(Map.of(DwcTerm.associatedMedia.qualifiedName(), "http://a.org/1"));
    er.setExtensions(
        Map.of(
            Extension.MULTIMEDIA.getRowType(),
            List.of(Map.of(DcTerm.identifier.qualifiedName(), "http://a.org/2")),
            Extension.IMAGE.getRowType(),
            List.of(Map.of(DcTerm.identifier.qualifiedName(), "http://a.org/3")),
            Extension.AUDUBON.getRowType(),
            List.of(Map.of(AcTerm.accessURI.qualifiedName(), "http://a.org/4")),
            Extension.DNA_DERIVED_DATA.getRowType(),
            List.of(
                Map.of(
                    GbifDnaTerm.dna_sequence.qualifiedName(), "ACGT",
                    MixsTerm.target_gene.qualifiedName(), "Test"))));
    Occurrence split = split(er, METADATA);
    for (int i = 1; i <= 4; i++) {
      assertTrue(split.getMultimedia().contains("http://a.org/" + i), split.getMultimedia());
    }
    JsonNode dna = Terms.MAPPER.readTree(split.getDnaDerivedData());
    assertEquals(
        "Test",
        dna.at("/dnaDerivedDataItems/0/targetGene/concept").asText(),
        split.getDnaDerivedData());

    Occurrence without = split(record(Map.of("x", "y")), METADATA);
    assertFalse(without.getMultimedia().contains("multimediaItems"));
    assertFalse(without.getDnaDerivedData().contains("dnaDerivedDataItems"));
  }

  @Test
  void keepsTheVerbatimValuesForTheTable() throws Exception {
    ExtendedRecord er =
        record(Map.of(DwcTerm.locality.qualifiedName(), " a ", DwcTerm.sex.qualifiedName(), ""));
    String title = DcTerm.title.qualifiedName();
    er.setExtensions(
        Map.of(
            Extension.MULTIMEDIA.getRowType(),
            List.of(Map.of(DcTerm.identifier.qualifiedName(), "http://a.org/1", title, " a\nb ")),
            "http://example.org/unknown",
            List.of(Map.of(title, "a"))));
    Occurrence split = split(er, METADATA);
    ExtendedRecord verbatim = Terms.MAPPER.readValue(split.getVerbatim(), ExtendedRecord.class);
    assertEquals(Map.of(DwcTerm.locality.qualifiedName(), " a "), verbatim.getCoreTerms());
    assertEquals(Set.of(Extension.MULTIMEDIA.getRowType()), verbatim.getExtensions().keySet());
    assertEquals(
        "a b", verbatim.getExtensions().get(Extension.MULTIMEDIA.getRowType()).get(0).get(title));

    // All but the lookups, which are null if there was nothing to look up
    String[] columns = {
      "verbatim",
      "basic",
      "temporal",
      "multimedia",
      "dnaDerivedData",
      "location",
      "taxon",
      "grscicoll"
    };
    Object[] values = {
      split.getVerbatim(),
      split.getBasic(),
      split.getTemporal(),
      split.getMultimedia(),
      split.getDnaDerivedData(),
      null,
      null,
      null
    };
    StructType schema = new StructType();
    for (String column : columns) {
      schema = schema.add(column, "string");
    }
    OccurrenceHdfsRecord row =
        new FlatTable(METADATA).call(new GenericRowWithSchema(values, schema));
    assertEquals("a", row.getV_locality());
    assertEquals(List.of(Extension.MULTIMEDIA.getRowType()), row.getDwcaextension());
  }

  @Test
  void aFailedLookupIsNotHidden() {
    String terms =
        "{\"%s\":\"1\",\"%s\":\"1\"}"
            .formatted(
                DwcTerm.decimalLatitude.qualifiedName(), DwcTerm.decimalLongitude.qualifiedName());
    assertThrows(
        IllegalStateException.class,
        () -> new LocationUdf(METADATA, Map.of(), r -> fail()).call(terms, null));
    assertThrows(
        IllegalStateException.class,
        () -> new TaxonomyUdf(List.of("a"), r -> fail()).call("{}", null));
    String specimen =
        "{\"%s\":\"PreservedSpecimen\",\"%s\":\"K\"}"
            .formatted(
                DwcTerm.basisOfRecord.qualifiedName(), DwcTerm.institutionCode.qualifiedName());
    assertThrows(
        IllegalStateException.class, () -> new GrscicollUdf(METADATA, r -> fail()).call(specimen));
  }

  private static <T> T fail() {
    throw new IllegalStateException("down");
  }
}
