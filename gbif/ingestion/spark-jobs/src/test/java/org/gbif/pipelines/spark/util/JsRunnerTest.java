package org.gbif.pipelines.spark.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.Map;
import org.gbif.pipelines.spark.pojo.JsResult;
import org.graalvm.polyglot.Value;
import org.junit.Test;

public class JsRunnerTest {

  private static final String SCRIPT = "/js/test.js";
  private static final String FUNCTION = "describeRecord";

  private static final String JSON =
      "{\"id\":\"1\",\"coreTerms\":{"
          + "\"http://rs.tdwg.org/dwc/terms/scientificName\":\"Panthera leo\","
          + "\"http://rs.tdwg.org/dwc/terms/countryCode\":\"KE\","
          + "\"http://rs.tdwg.org/dwc/terms/decimalLatitude\":\"-1.4\","
          + "\"http://rs.tdwg.org/dwc/terms/decimalLongitude\":\"35.0\","
          + "\"http://rs.tdwg.org/dwc/terms/locality\":\"\"}}";

  @Test
  public void convertToJavaObjectTest() {
    JsResult result;
    try (JsRunner js = JsRunner.create(SCRIPT, FUNCTION)) {
      result = JsResult.fromValue(js.execute(JSON));
    }

    // the converted object is still usable after the context is closed
    assertEquals("1", result.getId());
    assertEquals("Panthera leo", result.getScientificName());
    assertEquals(4, result.getCoreTermsCount());
    assertTrue(result.isHasCoordinates());
    assertEquals(
        List.of("countryCode", "decimalLatitude", "decimalLongitude", "scientificName"),
        result.getTerms());
    assertEquals("KE", result.getLocation().get("country"));
    // JS null values are kept as null map entries
    assertTrue(result.getLocation().containsKey("locality"));
    assertNull(result.getLocation().get("locality"));
  }

  @Test
  public void emptyRecordTest() {
    try (JsRunner js = JsRunner.create(SCRIPT, FUNCTION)) {
      JsResult result = JsResult.fromValue(js.execute((Object) null));
      assertNull(result.getId());
      assertNull(result.getScientificName());
      assertEquals(0, result.getCoreTermsCount());
      assertFalse(result.isHasCoordinates());
      assertTrue(result.getTerms().isEmpty());
    }
  }

  @Test
  public void rawValueTest() {
    try (JsRunner js = JsRunner.create(SCRIPT, FUNCTION)) {
      Value value = js.execute(JSON);
      assertTrue(value.hasMembers());
      // a member that doesn't exist is Java null; a JS null is a Value with isNull()
      assertNull(value.getMember("doesNotExist"));
      assertTrue(value.getMember("location").getMember("locality").isNull());
      // numbers and booleans
      assertEquals(4, value.getMember("coreTermsCount").asInt());
      assertTrue(value.getMember("hasCoordinates").asBoolean());
      // arrays
      assertTrue(value.getMember("terms").hasArrayElements());
      assertEquals(4, value.getMember("terms").getArraySize());
      assertEquals("countryCode", value.getMember("terms").getArrayElement(0).asString());
    }
  }

  @Test
  public void liveViewsFailAfterCloseTest() {
    Map<?, ?> liveLocation;
    try (JsRunner js = JsRunner.create(SCRIPT, FUNCTION)) {
      liveLocation = js.execute(JSON).getMember("location").as(Map.class);
      assertEquals("KE", liveLocation.get("country"));
    }
    // Value.as(Map/List) are views backed by the closed context: that's why JsValues copies them
    assertThrows(IllegalStateException.class, () -> liveLocation.get("country"));
  }

  @Test
  public void missingFunctionTest() {
    assertThrows(IllegalArgumentException.class, () -> JsRunner.create(SCRIPT, "doesNotExist"));
  }

  @Test
  public void missingScriptTest() {
    assertThrows(IllegalArgumentException.class, () -> JsRunner.create("/js/nope.js", FUNCTION));
  }
}
