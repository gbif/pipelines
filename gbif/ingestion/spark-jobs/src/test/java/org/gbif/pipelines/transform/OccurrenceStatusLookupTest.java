package org.gbif.pipelines.transform;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.function.Function;
import org.gbif.api.vocabulary.OccurrenceStatus;
import org.gbif.dwc.terms.DwcTerm;
import org.gbif.pipelines.core.interpreters.core.VocabularyInterpreter;
import org.gbif.pipelines.core.parsers.vocabulary.VocabularyService;
import org.gbif.vocabulary.lookup.InMemoryVocabularyLookup;
import org.junit.Test;

public class OccurrenceStatusLookupTest {

  private static VocabularyService service() {
    return VocabularyService.builder()
        .vocabularyLookup(
            DwcTerm.occurrenceStatus.qualifiedName(),
            InMemoryVocabularyLookup.newBuilder()
                .from(
                    Thread.currentThread()
                        .getContextClassLoader()
                        .getResourceAsStream("vocab/OccurrenceStatus.json"))
                .build())
        .build();
  }

  @Test
  public void lookupDeprecatedPresentResolvesToDetected() {
    Function<String, OccurrenceStatus> lookup =
        VocabularyInterpreter.occurrenceStatusLookup(service());
    assertEquals(OccurrenceStatus.DETECTED, lookup.apply("present"));
    assertEquals(OccurrenceStatus.DETECTED, lookup.apply("PRESENT"));
    assertEquals(OccurrenceStatus.DETECTED, lookup.apply("Detected"));
  }

  @Test
  public void lookupDeprecatedAbsentResolvesToNotDetected() {
    Function<String, OccurrenceStatus> lookup =
        VocabularyInterpreter.occurrenceStatusLookup(service());
    assertEquals(OccurrenceStatus.NOT_DETECTED, lookup.apply("absent"));
    assertEquals(OccurrenceStatus.NOT_DETECTED, lookup.apply("ABSENT"));
    assertEquals(OccurrenceStatus.NOT_DETECTED, lookup.apply("NotDetected"));
  }

  @Test
  public void lookupUnknownReturnsNull() {
    Function<String, OccurrenceStatus> lookup =
        VocabularyInterpreter.occurrenceStatusLookup(service());
    assertNull(lookup.apply("blabla"));
  }

  @Test
  public void conceptNameMapping() {
    assertEquals(OccurrenceStatus.DETECTED, VocabularyInterpreter.toOccurrenceStatus("Detected"));
    assertEquals(OccurrenceStatus.DETECTED, VocabularyInterpreter.toOccurrenceStatus("Present"));
    assertEquals(
        OccurrenceStatus.NOT_DETECTED, VocabularyInterpreter.toOccurrenceStatus("NotDetected"));
    assertEquals(OccurrenceStatus.NOT_DETECTED, VocabularyInterpreter.toOccurrenceStatus("Absent"));
    assertNull(VocabularyInterpreter.toOccurrenceStatus("unknown"));
  }
}
