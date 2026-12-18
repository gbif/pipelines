package org.gbif.pipelines.coordinator;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import org.junit.jupiter.api.Test;

class OccurrenceInterpretationDistributedCallbackTest {

  /** The same cases as the balancer's VerbatimMessageHandlerPhylogenyTest, both must agree */
  @Test
  void onlyPhylogenyTest() {
    assertTrue(OccurrenceInterpretationDistributedCallback.onlyPhylogeny(Set.of("PHYLOGENY")));
    assertTrue(OccurrenceInterpretationDistributedCallback.onlyPhylogeny(Set.of("phylogeny")));
    assertTrue(OccurrenceInterpretationDistributedCallback.onlyPhylogeny(Set.of(" Phylogeny ")));
    assertFalse(
        OccurrenceInterpretationDistributedCallback.onlyPhylogeny(
            Set.of("PHYLOGENY", "MULTI_TAXONOMY")));
    assertFalse(OccurrenceInterpretationDistributedCallback.onlyPhylogeny(Set.of("ALL")));
    assertFalse(OccurrenceInterpretationDistributedCallback.onlyPhylogeny(Set.of("PHYLOGENIES")));
    assertFalse(OccurrenceInterpretationDistributedCallback.onlyPhylogeny(Set.of()));
    assertFalse(OccurrenceInterpretationDistributedCallback.onlyPhylogeny(null));
  }
}
