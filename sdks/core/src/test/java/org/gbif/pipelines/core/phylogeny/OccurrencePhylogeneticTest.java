package org.gbif.pipelines.core.phylogeny;

import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_FILE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_TIP_ID;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_TIP_LABEL;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.gbif.api.vocabulary.Extension;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IssueRecord;
import org.gbif.pipelines.io.avro.MultiTaxonRecord;
import org.gbif.pipelines.io.avro.RankedNameWithAuthorship;
import org.gbif.pipelines.io.avro.TaxonRecord;
import org.junit.Assert;
import org.junit.Test;

public class OccurrencePhylogeneticTest {

  @Test
  public void withTaxonomyTest() {
    OccurrencePhylogenetic occurrence =
        only(
            OccurrencePhylogenetic.from(
                verbatim(row(" Puma_concolor ", "cats.nex", "tree_a")),
                "1001",
                taxon(
                    taxonRecord(
                        OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY,
                        "2435099",
                        "Puma concolor (Linnaeus, 1771)",
                        "TAXON_MATCH_FUZZY",
                        "TAXON_MATCH_HIGHERRANK"),
                    taxonRecord("other-checklist", "999", "Other name"))));

    Assert.assertEquals("1001", occurrence.getGbifId());
    Assert.assertEquals("Puma_concolor", occurrence.getTipId());
    Assert.assertEquals("cats.nex", occurrence.getFileName());
    Assert.assertEquals("tree_a", occurrence.getTreeName());
    // only the default checklist is used
    Assert.assertEquals(
        "Puma concolor (Linnaeus, 1771)", occurrence.getTaxonomy().getScientificName());
    Assert.assertEquals("2435099", occurrence.getTaxonomy().getTaxonKey());
    Assert.assertEquals(
        "TAXON_MATCH_FUZZY|TAXON_MATCH_HIGHERRANK", occurrence.getTaxonomy().getMatchIssues());
  }

  @Test
  public void withoutTaxonomyTest() {
    OccurrencePhylogenetic occurrence =
        only(OccurrencePhylogenetic.from(verbatim(row("Puma_concolor", null, " ")), "1001", null));

    Assert.assertEquals("Puma_concolor", occurrence.getTipId());
    Assert.assertNull(occurrence.getFileName());
    Assert.assertNull(occurrence.getTreeName());
    Assert.assertNull(occurrence.getTaxonomy().getScientificName());
    Assert.assertNull(occurrence.getTaxonomy().getTaxonKey());
    Assert.assertNull(occurrence.getTaxonomy().getMatchIssues());
  }

  @Test
  public void severalRowsTest() {
    List<OccurrencePhylogenetic> occurrences =
        OccurrencePhylogenetic.from(
            verbatim(
                row("Puma_concolor", "cats.nex", null),
                // no tip id, skipped
                row(" ", "cats.nex", null),
                row("P_concolor", "felids.nwk", null)),
            "1001",
            null);

    Assert.assertEquals(2, occurrences.size());
    Assert.assertEquals("cats.nex", occurrences.get(0).getFileName());
    Assert.assertEquals("Puma_concolor", occurrences.get(0).getTipId());
    Assert.assertEquals("felids.nwk", occurrences.get(1).getFileName());
    Assert.assertEquals("P_concolor", occurrences.get(1).getTipId());
    Assert.assertTrue(occurrences.stream().allMatch(o -> o.getGbifId().equals("1001")));
  }

  @Test
  public void draftTipLabelTest() {
    // published with the draft term
    Map<String, String> draft = new HashMap<>();
    draft.put(PHYLOGENETIC_TREE_TIP_LABEL, "Puma");
    draft.put(PHYLOGENETIC_TREE_FILE_NAME, "cats.nex");
    // both, the current term wins
    Map<String, String> both = row("Felis", "cats.nex", null);
    both.put(PHYLOGENETIC_TREE_TIP_LABEL, "ignored");

    List<OccurrencePhylogenetic> occurrences =
        OccurrencePhylogenetic.from(verbatim(draft, both), "1", null);

    Assert.assertEquals(
        List.of("Puma", "Felis"),
        occurrences.stream().map(OccurrencePhylogenetic::getTipId).toList());
  }

  @Test
  public void noExtensionTest() {
    // no extension
    Assert.assertTrue(
        OccurrencePhylogenetic.from(ExtendedRecord.newBuilder().setId("1").build(), "1001", null)
            .isEmpty());
    // no tip id
    Assert.assertTrue(
        OccurrencePhylogenetic.from(verbatim(row(" ", "cats.nex", null)), "1", null).isEmpty());
  }

  private static OccurrencePhylogenetic only(List<OccurrencePhylogenetic> occurrences) {
    Assert.assertEquals(1, occurrences.size());
    return occurrences.get(0);
  }

  private static Map<String, String> row(String tipId, String fileName, String treeName) {
    Map<String, String> row = new HashMap<>();
    row.put(PHYLOGENETIC_TREE_TIP_ID, tipId);
    if (fileName != null) {
      row.put(PHYLOGENETIC_TREE_FILE_NAME, fileName);
    }
    if (treeName != null) {
      row.put(PHYLOGENETIC_TREE_NAME, treeName);
    }
    return row;
  }

  @SafeVarargs
  private static ExtendedRecord verbatim(Map<String, String>... rows) {
    Map<String, List<Map<String, String>>> extensions = new HashMap<>();
    extensions.put(Extension.PHYLOGENETIC_MATERIAL_CITATION.getRowType(), Arrays.asList(rows));
    return ExtendedRecord.newBuilder().setId("1").setExtensions(extensions).build();
  }

  private static MultiTaxonRecord taxon(TaxonRecord... records) {
    return MultiTaxonRecord.newBuilder().setId("1").setTaxonRecords(Arrays.asList(records)).build();
  }

  private static TaxonRecord taxonRecord(
      String checklistKey, String key, String name, String... issues) {
    return TaxonRecord.newBuilder()
        .setId("1")
        .setDatasetKey(checklistKey)
        .setUsage(RankedNameWithAuthorship.newBuilder().setKey(key).setName(name).build())
        .setIssues(IssueRecord.newBuilder().setIssueList(Arrays.asList(issues)).build())
        .build();
  }
}
