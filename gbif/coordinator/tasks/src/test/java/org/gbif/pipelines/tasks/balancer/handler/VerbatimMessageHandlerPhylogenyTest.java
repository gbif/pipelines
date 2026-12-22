package org.gbif.pipelines.tasks.balancer.handler;

import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.gbif.api.model.pipelines.StepRunner;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.tasks.balancer.BalancerConfiguration;
import org.junit.Assert;
import org.junit.Test;

/** {@link VerbatimMessageHandler#runnerForPhylogeny}, with the registry's node count stubbed */
public class VerbatimMessageHandlerPhylogenyTest {

  private static final Function<String, OptionalLong> NOT_CALLED =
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
        runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE, key -> OptionalLong.of(threshold + 1)));
  }

  @Test
  public void smallTreesStayStandaloneTest() {
    long threshold = new BalancerConfiguration().switchPhylogenyLabelledNodesNumber;
    Assert.assertEquals(
        StepRunner.STANDALONE,
        runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE, key -> OptionalLong.of(threshold)));
    Assert.assertEquals(
        StepRunner.STANDALONE,
        runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE, key -> OptionalLong.of(0)));
  }

  @Test
  public void failedCountKeepsRunnerTest() {
    Assert.assertEquals(
        StepRunner.STANDALONE,
        runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE, key -> OptionalLong.empty()));
  }

  private static StepRunner runner(
      Set<String> interpretTypes,
      StepRunner runner,
      Function<String, OptionalLong> labelledNodeCount) {
    BalancerConfiguration config = new BalancerConfiguration();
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
