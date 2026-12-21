package org.gbif.pipelines.tasks.balancer.handler;

import java.util.Set;
import java.util.UUID;
import java.util.function.ToLongFunction;
import org.gbif.api.model.pipelines.StepRunner;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.tasks.balancer.BalancerConfiguration;
import org.junit.Assert;
import org.junit.Test;

/** {@link VerbatimMessageHandler#runnerForPhylogeny}, with the registry's node count stubbed */
public class VerbatimMessageHandlerPhylogenyTest {

  private static final ToLongFunction<String> NOT_CALLED =
      key -> {
        throw new AssertionError("the registry must not be called");
      };

  @Test
  public void distributedRunnerIsKeptTest() {
    Assert.assertEquals(
        StepRunner.DISTRIBUTED, runner(Set.of("PHYLOGENY"), StepRunner.DISTRIBUTED, NOT_CALLED));
  }

  @Test
  public void onlyPhylogenyRunsAreCheckedTest() {
    // the normal pipeline, which builds the trees too, keeps its runner
    Assert.assertEquals(
        StepRunner.STANDALONE, runner(Set.of("ALL"), StepRunner.STANDALONE, NOT_CALLED));
    // a single step that isn't the trees
    Assert.assertEquals(
        StepRunner.STANDALONE, runner(Set.of("MULTI_TAXONOMY"), StepRunner.STANDALONE, NOT_CALLED));
    // the trees with another step
    Assert.assertEquals(
        StepRunner.STANDALONE,
        runner(Set.of("PHYLOGENY", "MULTI_TAXONOMY"), StepRunner.STANDALONE, NOT_CALLED));
  }

  @Test
  public void bigTreesGoDistributedTest() {
    long threshold = new BalancerConfiguration().switchPhylogenyLabelledNodesNumber;
    Assert.assertEquals(
        StepRunner.DISTRIBUTED,
        runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE, key -> threshold + 1));
  }

  @Test
  public void smallTreesStayStandaloneTest() {
    long threshold = new BalancerConfiguration().switchPhylogenyLabelledNodesNumber;
    Assert.assertEquals(
        StepRunner.STANDALONE,
        runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE, key -> threshold));
    Assert.assertEquals(
        StepRunner.STANDALONE, runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE, key -> 0));
  }

  @Test
  public void failedCountKeepsRunnerTest() {
    Assert.assertEquals(
        StepRunner.STANDALONE,
        runner(
            Set.of("PHYLOGENY"),
            StepRunner.STANDALONE,
            key -> {
              throw new IllegalStateException("registry unreachable");
            }));
  }

  private static StepRunner runner(
      Set<String> interpretTypes, StepRunner runner, ToLongFunction<String> labelledNodeCount) {
    BalancerConfiguration config = new BalancerConfiguration();
    config.stepConfig.registry.wsUrl = "http://registry.test/v1";
    return VerbatimMessageHandler.runnerForPhylogeny(
        config, message(interpretTypes), runner, labelledNodeCount);
  }

  private static PipelinesVerbatimMessage message(Set<String> interpretTypes) {
    return new PipelinesVerbatimMessage(
        UUID.randomUUID(),
        1,
        interpretTypes,
        Set.of("VERBATIM_TO_INTERPRETED"),
        StepRunner.STANDALONE.name(),
        null,
        null,
        null,
        null,
        null,
        null);
  }
}
