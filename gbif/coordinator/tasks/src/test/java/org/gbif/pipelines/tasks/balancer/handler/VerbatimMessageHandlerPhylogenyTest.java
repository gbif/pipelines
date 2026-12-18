package org.gbif.pipelines.tasks.balancer.handler;

import java.util.Set;
import java.util.UUID;
import org.gbif.api.model.pipelines.StepRunner;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.tasks.balancer.BalancerConfiguration;
import org.junit.Assert;
import org.junit.Test;

/**
 * The cases of {@link VerbatimMessageHandler#withPhylogeny} that don't need the registry. The
 * registry client is a JVM-wide singleton, so the node counts are tested in the client's tests.
 */
public class VerbatimMessageHandlerPhylogenyTest {

  /** The same cases as the coordinator's OccurrenceInterpretationDistributedCallbackTest */
  @Test
  public void onlyPhylogenyTest() {
    // as OccurrenceInterpretType.fromString reads it: any case, spaces around
    Assert.assertTrue(VerbatimMessageHandler.onlyPhylogeny(Set.of("PHYLOGENY")));
    Assert.assertTrue(VerbatimMessageHandler.onlyPhylogeny(Set.of("phylogeny")));
    Assert.assertTrue(VerbatimMessageHandler.onlyPhylogeny(Set.of(" Phylogeny ")));
    Assert.assertFalse(VerbatimMessageHandler.onlyPhylogeny(Set.of("PHYLOGENY", "MULTI_TAXONOMY")));
    Assert.assertFalse(VerbatimMessageHandler.onlyPhylogeny(Set.of("ALL")));
    Assert.assertFalse(VerbatimMessageHandler.onlyPhylogeny(Set.of("PHYLOGENIES")));
    Assert.assertFalse(VerbatimMessageHandler.onlyPhylogeny(Set.of()));
    Assert.assertFalse(VerbatimMessageHandler.onlyPhylogeny(null));
  }

  @Test
  public void distributedRunnerIsKeptTest() {
    Assert.assertEquals(
        StepRunner.DISTRIBUTED,
        VerbatimMessageHandler.withPhylogeny(
            config(),
            message(Set.of("ALL"), Set.of("VERBATIM_TO_INTERPRETED")),
            StepRunner.DISTRIBUTED));
  }

  @Test
  public void onlyPhylogenyRunsAreCheckedTest() {
    // the normal pipeline, which builds the trees too, keeps its runner
    Assert.assertEquals(
        StepRunner.STANDALONE,
        VerbatimMessageHandler.withPhylogeny(
            config(),
            message(Set.of("ALL"), Set.of("VERBATIM_TO_INTERPRETED")),
            StepRunner.STANDALONE));
    // a single step that isn't the trees
    Assert.assertEquals(
        StepRunner.STANDALONE,
        VerbatimMessageHandler.withPhylogeny(
            config(),
            message(Set.of("MULTI_TAXONOMY"), Set.of("VERBATIM_TO_INTERPRETED")),
            StepRunner.STANDALONE));
    // the trees with another step
    Assert.assertEquals(
        StepRunner.STANDALONE,
        VerbatimMessageHandler.withPhylogeny(
            config(),
            message(Set.of("PHYLOGENY", "MULTI_TAXONOMY"), Set.of("VERBATIM_TO_INTERPRETED")),
            StepRunner.STANDALONE));
  }

  @Test
  public void unreachableRegistryKeepsRunnerTest() {
    Assert.assertEquals(
        StepRunner.STANDALONE,
        VerbatimMessageHandler.withPhylogeny(
            config(),
            message(Set.of("PHYLOGENY"), Set.of("VERBATIM_TO_INTERPRETED")),
            StepRunner.STANDALONE));
  }

  private static BalancerConfiguration config() {
    BalancerConfiguration config = new BalancerConfiguration();
    // nothing listens there
    config.stepConfig.registry.wsUrl = "http://localhost:1/v1";
    return config;
  }

  private static PipelinesVerbatimMessage message(
      Set<String> interpretTypes, Set<String> pipelineSteps) {
    return new PipelinesVerbatimMessage(
        UUID.randomUUID(),
        1,
        interpretTypes,
        pipelineSteps,
        StepRunner.STANDALONE.name(),
        null,
        null,
        null,
        null,
        null,
        null);
  }
}
