package org.gbif.pipelines.spark.dna;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.List;
import java.util.Map;
import org.gbif.pipelines.core.pojo.DnaClassification;
import org.graalvm.polyglot.PolyglotException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class JsScriptDnaClassifierTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final Map<String, Object> OCCURRENCE =
      Map.of(
          "gbifID",
          "1",
          "nucleotideSequence",
          List.of(Map.of("nucleotideSequenceID", "94f677d404ce687adf9db5575b25d4d9")));

  private static JsScriptDnaClassifier classifier;

  @BeforeAll
  static void createClassifier() {
    classifier = JsScriptDnaClassifier.create();
  }

  @AfterAll
  static void closeClassifier() {
    classifier.close();
  }

  /** The hits of one sequence, from the labs endpoint example. */
  private static ObjectNode exampleHits() throws Exception {
    try (InputStream in =
        JsScriptDnaClassifierTest.class.getResourceAsStream("/dna/vsearch-hits.json")) {
      return (ObjectNode) MAPPER.readTree(in);
    }
  }

  private static ObjectNode hit(int hitRank, double identity, String genus) {
    return MAPPER
        .createObjectNode()
        .put("hitRank", hitRank)
        .put("identity", identity)
        .put("ID", genus + "-" + hitRank)
        .put("scientificName", genus)
        .put("taxonRank", "genus")
        .put("genus", genus);
  }

  private static ObjectNode sequenceHits(String id, ObjectNode... hits) {
    ObjectNode sequenceHits = MAPPER.createObjectNode().put("nucleotideSequenceID", id);
    ArrayNode array = sequenceHits.putArray("hits");
    for (ObjectNode hit : hits) {
      array.add(hit);
    }
    return sequenceHits;
  }

  @Test
  void highestIdentityHitIsReturned() throws Exception {
    DnaClassification classification =
        classifier.classifyValues(OCCURRENCE, Map.of(), List.of(exampleHits()));

    assertEquals("Spadicoides", classification.getScientificName());
    assertEquals("genus", classification.getTaxonRank());
    assertEquals("Fungi", classification.getKingdom());
    assertEquals("Ascomycota", classification.getPhylum());
    assertEquals("Sordariomycetes", classification.getClazz());
    assertEquals("Xenospadicoidales", classification.getOrder());
    assertEquals("Xenospadicoidaceae", classification.getFamily());
    assertEquals("Spadicoides", classification.getGenus());
    assertNull(classification.getSpecies());
    assertEquals(
        "Best vsearch hit SH0070198.10FU with 97.4% identity", classification.getRemarks());
  }

  @Test
  void highestIdentityAcrossAllTheSequences() {
    DnaClassification classification =
        classifier.classifyValues(
            OCCURRENCE,
            Map.of(),
            List.of(
                sequenceHits("a", hit(1, 98.0, "Aaa"), hit(2, 97.0, "Bbb")),
                sequenceHits("b", hit(1, 99.1, "Ccc"))));

    assertEquals("Ccc", classification.getGenus());
  }

  @Test
  void tiesGoToTheLowestHitRank() {
    DnaClassification classification =
        classifier.classifyValues(
            OCCURRENCE,
            Map.of(),
            List.of(
                sequenceHits("a", hit(2, 99.0, "Aaa")), sequenceHits("b", hit(1, 99.0, "Bbb"))));

    assertEquals("Bbb", classification.getGenus());
  }

  @Test
  void hitsWithoutTaxonomyAreSkipped() throws Exception {
    ObjectNode noTaxonomy =
        MAPPER.createObjectNode().put("hitRank", 1).put("identity", 99.9).put("ID", "x");

    DnaClassification classification =
        classifier.classifyValues(
            OCCURRENCE, Map.of(), List.of(sequenceHits("a", noTaxonomy, hit(2, 90.0, "Aaa"))));

    assertEquals("Aaa", classification.getGenus());
  }

  @Test
  void namesAreKeptAsInTheHits() throws Exception {
    ObjectNode species = (ObjectNode) exampleHits().get("hits").get(1);

    DnaClassification classification =
        classifier.classifyValues(OCCURRENCE, Map.of(), List.of(sequenceHits("a", species)));

    assertEquals("Spadicoides_hyalostoma", classification.getScientificName());
    assertEquals("Spadicoides_hyalostoma", classification.getSpecies());
    assertEquals("species", classification.getTaxonRank());
  }

  @Test
  void noHitsNoClassification() {
    assertNull(classifier.classifyValues(OCCURRENCE, Map.of(), List.of(sequenceHits("a"))));
    assertNull(classifier.classifyValues(OCCURRENCE, Map.of(), List.of()));
    assertNull(classifier.classifyValues(OCCURRENCE, null, null));
  }

  @Test
  void scriptWithoutTheFunctionFails() {
    try (JsScriptDnaClassifier empty =
        JsScriptDnaClassifier.fromSource("const x = 1;", "empty.js")) {
      IllegalStateException ex =
          assertThrows(
              IllegalStateException.class, () -> empty.classifyValues(OCCURRENCE, null, null));
      assertTrue(ex.getMessage().contains("classify"));
    }
  }

  @Test
  void missingScriptFails() {
    assertThrows(
        IllegalArgumentException.class, () -> JsScriptDnaClassifier.fromClasspath("nope.js"));
  }

  @Test
  void scriptErrorsArePropagated() {
    try (JsScriptDnaClassifier failing =
        JsScriptDnaClassifier.fromSource(
            "function classify() { throw new Error('boom'); }", "failing.js")) {
      PolyglotException ex =
          assertThrows(
              PolyglotException.class, () -> failing.classifyValues(OCCURRENCE, null, null));
      assertTrue(ex.getMessage().contains("boom"));
    }
  }

  /** The script can't reach Java classes, files or the network. */
  @Test
  void scriptHasNoHostAccess() {
    try (JsScriptDnaClassifier hostAccess =
        JsScriptDnaClassifier.fromSource(
            "function classify() { return {classification: {remarks: typeof Java}}; }",
            "host.js")) {
      assertEquals("undefined", hostAccess.classifyValues(OCCURRENCE, null, null).getRemarks());
    }
  }

  /** The classifier is created on the driver and sent to the Spark tasks. */
  @Test
  void classifierIsSerializable() throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(classifier);
    }
    try (ObjectInputStream in =
            new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        JsScriptDnaClassifier copy = (JsScriptDnaClassifier) in.readObject()) {
      assertNull(copy.classifyValues(OCCURRENCE, Map.of(), List.of()));
    }
  }

  /** The shared engine reuses parsed code only for the same content, so a changed script is run. */
  @Test
  void changedScriptWithTheSameNameIsRun() {
    String script = "function classify() { return {classification: {remarks: '%s'}}; }";
    try (JsScriptDnaClassifier first =
            JsScriptDnaClassifier.fromSource(script.formatted("v1"), "changing.js");
        JsScriptDnaClassifier second =
            JsScriptDnaClassifier.fromSource(script.formatted("v2"), "changing.js")) {
      assertEquals("v1", first.classifyValues(OCCURRENCE, null, null).getRemarks());
      assertEquals("v2", second.classifyValues(OCCURRENCE, null, null).getRemarks());
    }
  }
}
