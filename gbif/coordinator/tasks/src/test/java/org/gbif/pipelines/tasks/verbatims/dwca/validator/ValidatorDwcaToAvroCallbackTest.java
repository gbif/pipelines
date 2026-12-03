package org.gbif.pipelines.tasks.verbatims.dwca.validator;

import static org.gbif.api.model.pipelines.InterpretationType.RecordType.getAllValidatorInterpretationAsString;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.gbif.dwc.Archive;
import org.gbif.pipelines.core.utils.DwcaUtils;
import org.junit.Test;

public class ValidatorDwcaToAvroCallbackTest {

  /** An archive with an unknown extension (null type) used to fail every orchestrated DwC-A. */
  @Test
  public void interpretTypesDropsUnknownExtensions() {
    Set<String> extensions = new HashSet<>(Arrays.asList("MULTIMEDIA", null));

    Set<String> types = ValidatorDwcaToAvroCallback.interpretTypes(extensions);

    assertTrue(types.contains("MULTIMEDIA"));
    assertTrue(types.containsAll(getAllValidatorInterpretationAsString()));
    assertFalse(types.stream().anyMatch(t -> t == null));
  }

  @Test
  public void interpretTypesWithoutExtensions() {
    Set<String> types = ValidatorDwcaToAvroCallback.interpretTypes(new HashSet<>());

    assertEquals(new HashSet<>(getAllValidatorInterpretationAsString()), new HashSet<>(types));
  }

  /** The core's declared terms, including a column empty in every record, as validator-ws had. */
  @Test
  public void occurrenceTermsOfAnOccurrenceCore() throws Exception {
    List<String> terms =
        ValidatorDwcaToAvroCallback.occurrenceTerms(
            archive("1c1b4c6e-0b7a-4a4e-9a3e-2f6b1d1e0001"));

    assertEquals(31, terms.size());
    assertTrue(terms.contains("http://rs.tdwg.org/dwc/terms/ownerInstitutionCode"));
    assertEquals(terms.stream().sorted().toList(), terms);
  }

  /** An event archive: the occurrence extension's terms, not the event core's. */
  @Test
  public void occurrenceTermsOfAnEventArchive() throws Exception {
    Archive archive = archive("1c1b4c6e-0b7a-4a4e-9a3e-2f6b1d1e0003");

    List<String> terms = ValidatorDwcaToAvroCallback.occurrenceTerms(archive);

    archive.getExtensions().stream()
        .filter(e -> e.getRowType().qualifiedName().endsWith("/Occurrence"))
        .flatMap(e -> e.getTerms().stream())
        .forEach(t -> assertTrue(terms.contains(t.qualifiedName())));
    archive.getCore().getTerms().stream()
        .filter(t -> archive.getExtensions().stream().noneMatch(e -> e.getTerms().contains(t)))
        .forEach(t -> assertFalse(terms.contains(t.qualifiedName())));
  }

  private static Archive archive(String key) throws Exception {
    Path dir =
        Paths.get(
            ValidatorDwcaToAvroCallbackTest.class.getResource("/dataset/dwca/" + key).toURI());
    return DwcaUtils.fromLocationSkipValidation(dir);
  }
}
