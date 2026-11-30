package org.gbif.pipelines.core.phylogeny;

import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_FILE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_NAME;
import static org.gbif.pipelines.core.phylogeny.PhylogeneticMaterialCitationTerms.PHYLOGENETIC_TREE_TIP_LABEL;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.gbif.api.vocabulary.Extension;
import org.gbif.pipelines.core.converters.OccurrenceJsonConverter;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.IdentifierRecord;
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
        OccurrencePhylogenetic.from(
            verbatim(row(" Puma_concolor ", "cats.nex", "tree_a")),
            identifier("1001"),
            taxon(
                taxonRecord(
                    OccurrenceJsonConverter.DEFAULT_TAXONOMY_KEY,
                    "2435099",
                    "Puma concolor (Linnaeus, 1771)",
                    "TAXON_MATCH_FUZZY",
                    "TAXON_MATCH_HIGHERRANK"),
                taxonRecord("other-checklist", "999", "Other name")));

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
        OccurrencePhylogenetic.from(
            verbatim(row("Puma_concolor", null, " ")), identifier("1001"), null);

    Assert.assertEquals("Puma_concolor", occurrence.getTipId());
    Assert.assertNull(occurrence.getFileName());
    Assert.assertNull(occurrence.getTreeName());
    Assert.assertNull(occurrence.getTaxonomy().getScientificName());
    Assert.assertNull(occurrence.getTaxonomy().getTaxonKey());
    Assert.assertNull(occurrence.getTaxonomy().getMatchIssues());
  }

  @Test
  public void noExtensionTest() {
    // no extension
    Assert.assertNull(
        OccurrencePhylogenetic.from(
            ExtendedRecord.newBuilder().setId("1").build(), identifier("1001"), null));
    // no tip id
    Assert.assertNull(
        OccurrencePhylogenetic.from(verbatim(row(" ", "cats.nex", null)), identifier("1"), null));
  }

  private static Map<String, String> row(String tipId, String fileName, String treeName) {
    Map<String, String> row = new HashMap<>();
    row.put(PHYLOGENETIC_TREE_TIP_LABEL, tipId);
    if (fileName != null) {
      row.put(PHYLOGENETIC_TREE_FILE_NAME, fileName);
    }
    if (treeName != null) {
      row.put(PHYLOGENETIC_TREE_NAME, treeName);
    }
    return row;
  }

  private static ExtendedRecord verbatim(Map<String, String> row) {
    Map<String, List<Map<String, String>>> extensions = new HashMap<>();
    extensions.put(
        Extension.PHYLOGENETIC_MATERIAL_CITATION.getRowType(), Collections.singletonList(row));
    return ExtendedRecord.newBuilder().setId("1").setExtensions(extensions).build();
  }

  private static IdentifierRecord identifier(String gbifId) {
    return IdentifierRecord.newBuilder().setId("1").setInternalId(gbifId).build();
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
