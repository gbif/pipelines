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

public class MarineRegionParserTest {

  private static final KeyValueStore<GeocodeRequest, GeocodeResponse> KEY_VALUE_STORE;

  static {
    KeyValueTestStore store = new KeyValueTestStore();
    store.put(
        GeocodeRequest.create(55.5d, 4.5d),
        new GeocodeResponse(
            Arrays.asList(
                location("Political", "NLD", 0d),
                location("MR", "1234", 0d),
                location("MR_EEZ", "5668", 0d),
                location("MR_IHO", "2350", 0d),
                location("MR_LME", "22", 0d),
                // Duplicate, should be ignored
                location("MR_EEZ", "5668", 0d),
                // Nearby but not containing the point
                location("MR_IHO", "2351", 0.1d),
                location("GADM0", "NLD", 0d))));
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
  public void marineRegionsTest() {
    List<String> result = MarineRegionParser.parseMarineRegions(lr(55.5d, 4.5d), KEY_VALUE_STORE);
    assertEquals(Arrays.asList("1234", "5668", "2350", "22"), result);
  }

  @Test
  public void noMarineRegionsTest() {
    assertTrue(MarineRegionParser.parseMarineRegions(lr(10d, 10d), KEY_VALUE_STORE).isEmpty());
  }

  @Test
  public void interpreterTest() {
    ExtendedRecord er = ExtendedRecord.newBuilder().setId("1").build();

    LocationRecord marine = lr(55.5d, 4.5d);
    LocationInterpreter.interpretMarineRegionId(KEY_VALUE_STORE).accept(er, marine);
    assertEquals(Arrays.asList("1234", "5668", "2350", "22"), marine.getMarineRegionID());

    LocationRecord land = lr(10d, 10d);
    LocationInterpreter.interpretMarineRegionId(KEY_VALUE_STORE).accept(er, land);
    assertTrue(land.getMarineRegionID().isEmpty());
  }
}
