package org.gbif.pipelines.core.parsers.location.parser;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.gbif.kvs.KeyValueStore;
import org.gbif.kvs.geocode.GeocodeRequest;
import org.gbif.pipelines.core.interpreters.KeyValueTestStore;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.parsers.location.GeocodeKvStore;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.rest.client.geocode.GeocodeResponse;
import org.gbif.rest.client.geocode.GeocodeResponse.Location;
import org.junit.Test;

public class KbaSiteParserTest {

  private static final KeyValueStore<GeocodeRequest, GeocodeResponse> KEY_VALUE_STORE;

  static {
    KeyValueTestStore store = new KeyValueTestStore();
    store.put(
        GeocodeRequest.create(-0.5d, 36.5d),
        new GeocodeResponse(
            Arrays.asList(
                location("Political", "KEN", 0d),
                location("KBA", "6385", 0d),
                location("KBA", "6390", 0d),
                // Duplicate, should be ignored
                location("KBA", "6385", 0d),
                // Nearby but not containing the point
                location("KBA", "6400", 0.1d),
                location("MR_EEZ", "5668", 0d))));
    store.put(
        GeocodeRequest.create(10d, 10d),
        new GeocodeResponse(Arrays.asList(location("Political", "NGA", 0d))));
    KEY_VALUE_STORE = GeocodeKvStore.create(store);
  }

  private static Location location(String type, String id, Double distance) {
    Location location = new Location();
    location.setType(type);
    location.setId(id);
    location.setDistance(distance);
    return location;
  }

  private static LocationRecord lr(double lat, double lng) {
    return LocationRecord.newBuilder()
        .setId("1")
        .setDecimalLatitude(lat)
        .setDecimalLongitude(lng)
        .setHasCoordinate(true)
        .build();
  }

  @Test
  public void kbaSitesTest() {
    List<String> result = KbaSiteParser.parseKbaSites(lr(-0.5d, 36.5d), KEY_VALUE_STORE);
    assertEquals(Arrays.asList("6385", "6390"), result);
  }

  @Test
  public void noKbaSitesTest() {
    assertTrue(KbaSiteParser.parseKbaSites(lr(10d, 10d), KEY_VALUE_STORE).isEmpty());
  }

  @Test
  public void interpreterTest() {
    ExtendedRecord er = ExtendedRecord.newBuilder().setId("1").build();

    LocationRecord inKba = lr(-0.5d, 36.5d);
    LocationInterpreter.interpretKbaSiteId(KEY_VALUE_STORE).accept(er, inKba);
    assertEquals(Arrays.asList("6385", "6390"), inKba.getKbaSiteID());

    LocationRecord outside = lr(10d, 10d);
    LocationInterpreter.interpretKbaSiteId(KEY_VALUE_STORE).accept(er, outside);
    assertTrue(outside.getKbaSiteID().isEmpty());
  }
}
