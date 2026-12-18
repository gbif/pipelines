package org.gbif.pipelines.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class PhylogenyOutputWriterTest {

  @Test
  void writtenIssuesTest() {
    // no match can be inferred, it isn't written
    assertNull(PhylogenyOutputWriter.written("TAXON_MATCH_NONE"));
    assertNull(PhylogenyOutputWriter.written(null));
    assertEquals("TAXON_MATCH_HIGHERRANK", PhylogenyOutputWriter.written("TAXON_MATCH_HIGHERRANK"));
    assertEquals(
        "TAXON_MATCH_HIGHERRANK|TAXON_MATCH_FUZZY",
        PhylogenyOutputWriter.written("TAXON_MATCH_HIGHERRANK|TAXON_MATCH_NONE|TAXON_MATCH_FUZZY"));
  }

  @Test
  void branchLengthTest() {
    assertNull(PhylogenyOutputWriter.branchLength(null));
    assertEquals("0", PhylogenyOutputWriter.branchLength(0.0));
    assertEquals("0", PhylogenyOutputWriter.branchLength(-0.0));
    // no exponent, whatever the size
    assertEquals("0.000018", PhylogenyOutputWriter.branchLength(1.8E-5));
    assertEquals("10000000", PhylogenyOutputWriter.branchLength(1e7));
    assertEquals("100", PhylogenyOutputWriter.branchLength(100.0));
    assertEquals("0.12965", PhylogenyOutputWriter.branchLength(0.12965));
    // e.g. from neighbour joining
    assertEquals("-0.05", PhylogenyOutputWriter.branchLength(-0.05));
  }
}
