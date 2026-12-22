package org.gbif.pipelines.tasks.balancer.handler;

import java.io.IOException;
import java.util.Set;
import java.util.UUID;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.gbif.api.model.pipelines.StepRunner;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.tasks.balancer.BalancerConfiguration;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * {@link VerbatimMessageHandler#runnerForPhylogeny}, with a mock registry. A single one: the client
 * of the first registry URL is kept for the JVM, see {@code MetadataServiceFactory}.
 */
public class VerbatimMessageHandlerPhylogenyTest {

  private static final long THRESHOLD =
      new BalancerConfiguration().switchPhylogenyLabelledNodesNumber;

  private static final MockWebServer REGISTRY = new MockWebServer();

  // what the registry answers to every request
  private static volatile MockResponse response;
  private static volatile int requests;

  @BeforeClass
  public static void startRegistry() throws IOException {
    REGISTRY.setDispatcher(
        new Dispatcher() {
          @Override
          public MockResponse dispatch(RecordedRequest request) {
            requests++;
            return response;
          }
        });
    REGISTRY.start();
  }

  @AfterClass
  public static void stopRegistry() throws IOException {
    REGISTRY.shutdown();
  }

  @Before
  public void resetRegistry() {
    response = new MockResponse().setResponseCode(500);
    requests = 0;
  }

  @Test
  public void distributedRunnerIsKeptTest() {
    Assert.assertEquals(
        StepRunner.DISTRIBUTED, runner(Set.of("PHYLOGENY"), StepRunner.DISTRIBUTED));
    Assert.assertEquals(0, requests);
  }

  @Test
  public void onlyPhylogenyRunsAreCheckedTest() {
    // the normal pipeline, which builds the trees too, keeps its runner
    Assert.assertEquals(StepRunner.STANDALONE, runner(Set.of("ALL"), StepRunner.STANDALONE));
    // a single step that isn't the trees
    Assert.assertEquals(
        StepRunner.STANDALONE, runner(Set.of("MULTI_TAXONOMY"), StepRunner.STANDALONE));
    // the trees with another step
    Assert.assertEquals(
        StepRunner.STANDALONE,
        runner(Set.of("PHYLOGENY", "MULTI_TAXONOMY"), StepRunner.STANDALONE));
    Assert.assertEquals(0, requests);
  }

  @Test
  public void bigTreesGoDistributedTest() {
    response = labelledNodes(THRESHOLD + 1);
    Assert.assertEquals(StepRunner.DISTRIBUTED, runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE));
  }

  @Test
  public void smallTreesStayStandaloneTest() {
    response = labelledNodes(THRESHOLD);
    Assert.assertEquals(StepRunner.STANDALONE, runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE));
    // no archive
    response = new MockResponse().setResponseCode(404);
    Assert.assertEquals(StepRunner.STANDALONE, runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE));
  }

  @Test
  public void failedCountKeepsRunnerTest() {
    // the registry fails, see resetRegistry
    Assert.assertEquals(StepRunner.STANDALONE, runner(Set.of("PHYLOGENY"), StepRunner.STANDALONE));
  }

  private static StepRunner runner(Set<String> interpretTypes, StepRunner runner) {
    BalancerConfiguration config = new BalancerConfiguration();
    config.stepConfig.registry.wsUrl = REGISTRY.url("/").toString();
    return VerbatimMessageHandler.runnerForPhylogeny(config, message(interpretTypes), runner);
  }

  /** The registry's list of phylogenies, with a tree of that many labelled nodes */
  private static MockResponse labelledNodes(long count) {
    return new MockResponse()
        .setHeader("Content-Type", "application/json")
        .setBody(
            "[{\"fileName\":\"a.nex\",\"isValid\":true,"
                + "\"trees\":[{\"index\":0,\"labelledNodeCount\":"
                + count
                + "}]}]");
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
