package org.gbif.pipelines.connect;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Map;
import java.util.stream.Collectors;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.core.parsers.vocabulary.VocabularyService;
import org.junit.jupiter.api.Test;

class VocabulariesTest {

  /** A vocabulary with one concept. */
  static byte[] export(String concept) {
    return """
        {"metadata": {"version": "1"}, "vocabulary": {"name": "test"},
         "concepts": [{"key": 1, "name": "%s"}]}
        """
        .formatted(concept)
        .getBytes(UTF_8);
  }

  @Test
  void looksUpAfterBeingSentToAnExecutor() throws Exception {
    Map<String, String> concepts =
        Map.of(
            DwcTerm.lifeStage.qualifiedName(), "Adult",
            DwcTerm.sex.qualifiedName(), "Female",
            DwcTerm.typeStatus.qualifiedName(), "Holotype");
    Vocabularies sent =
        new Vocabularies(
            "test",
            concepts.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> export(e.getValue()))));

    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    new ObjectOutputStream(bytes).writeObject(sent);
    VocabularyService received =
        ((Vocabularies)
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray())).readObject())
            .get();

    assertEquals("Holotype", lookup(received, DwcTerm.typeStatus, "holotype"));
    // Numbers are removed from these two, as in the existing pipeline
    assertEquals("Adult", lookup(received, DwcTerm.lifeStage, "2 adult"));
    assertEquals("Female", lookup(received, DwcTerm.sex, "3 female"));
    assertEquals(null, lookup(received, DwcTerm.typeStatus, "2 holotype"));
  }

  private static String lookup(VocabularyService service, DwcTerm term, String value) {
    return service
        .get(term)
        .flatMap(l -> l.lookup(value))
        .map(c -> c.getConcept().getName())
        .orElse(null);
  }
}
