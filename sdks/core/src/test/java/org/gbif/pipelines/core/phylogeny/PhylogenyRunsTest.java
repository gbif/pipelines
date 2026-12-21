package org.gbif.pipelines.core.phylogeny;

import java.util.OptionalLong;
import java.util.Set;
import org.junit.Assert;
import org.junit.Test;

public class PhylogenyRunsTest {

  @Test
  public void isOnlyPhylogenyTest() {
    // as OccurrenceInterpretType.fromString reads it: any case, spaces around
    Assert.assertTrue(PhylogenyRuns.isOnlyPhylogeny(Set.of("PHYLOGENY")));
    Assert.assertTrue(PhylogenyRuns.isOnlyPhylogeny(Set.of("phylogeny")));
    Assert.assertTrue(PhylogenyRuns.isOnlyPhylogeny(Set.of(" Phylogeny ")));
    Assert.assertFalse(PhylogenyRuns.isOnlyPhylogeny(Set.of("PHYLOGENY", "MULTI_TAXONOMY")));
    Assert.assertFalse(PhylogenyRuns.isOnlyPhylogeny(Set.of("ALL")));
    Assert.assertFalse(PhylogenyRuns.isOnlyPhylogeny(Set.of("PHYLOGENIES")));
    Assert.assertFalse(PhylogenyRuns.isOnlyPhylogeny(Set.of()));
    Assert.assertFalse(PhylogenyRuns.isOnlyPhylogeny(null));
  }

  @Test
  public void labelledNodeCountTest() {
    Assert.assertEquals(
        OptionalLong.of(42), PhylogenyRuns.labelledNodeCount("dataset", "registry", key -> 42));
  }

  @Test
  public void failedLabelledNodeCountIsEmptyTest() {
    Assert.assertEquals(
        OptionalLong.empty(),
        PhylogenyRuns.labelledNodeCount(
            "dataset",
            "registry",
            key -> {
              throw new IllegalStateException("unreachable");
            }));
  }
}
