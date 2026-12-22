package org.gbif.pipelines.core.phylogeny;

import java.io.IOException;
import java.util.OptionalLong;
import java.util.Set;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.gbif.pipelines.core.config.model.RetryConfig;
import org.gbif.pipelines.core.config.model.WsConfig;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * With a single mock registry: the client of the first registry URL is kept for the JVM, see {@code
 * MetadataServiceFactory}.
 */
public class PhylogenyRunsTest {

  private static final MockWebServer REGISTRY = new MockWebServer();

  // what the registry answers to every request
  private static volatile MockResponse response;

  @BeforeClass
  public static void startRegistry() throws IOException {
    REGISTRY.setDispatcher(
        new Dispatcher() {
          @Override
          public MockResponse dispatch(RecordedRequest request) {
            return response;
          }
        });
    REGISTRY.start();
  }

  @AfterClass
  public static void stopRegistry() throws IOException {
    REGISTRY.shutdown();
  }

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
    response =
        new MockResponse()
            .setHeader("Content-Type", "application/json")
            .setBody(
                "[{\"fileName\":\"a.nex\",\"isValid\":true,"
                    + "\"trees\":[{\"index\":0,\"labelledNodeCount\":42}]}]");
    Assert.assertEquals(
        OptionalLong.of(42), PhylogenyRuns.labelledNodeCount("dataset", registry()));
  }

  @Test
  public void failedLabelledNodeCountIsEmptyTest() {
    response = new MockResponse().setResponseCode(500);
    Assert.assertEquals(
        OptionalLong.empty(), PhylogenyRuns.labelledNodeCount("dataset", registry()));
  }

  /** The mock registry, without retries */
  private static WsConfig registry() {
    RetryConfig retry = new RetryConfig();
    retry.setMaxAttempts(1);
    WsConfig registry = new WsConfig();
    registry.setWsUrl(REGISTRY.url("/").toString());
    registry.setRetryConfig(retry);
    return registry;
  }
}
