package org.gbif.pipelines.core.phylogeny;

import java.io.IOException;
import java.util.OptionalLong;
import java.util.Set;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.gbif.pipelines.core.config.model.RetryConfig;
import org.gbif.pipelines.core.config.model.WsConfig;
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
  public void labelledNodeCountTest() throws IOException {
    try (MockWebServer server = new MockWebServer()) {
      server.enqueue(
          new MockResponse()
              .setHeader("Content-Type", "application/json")
              .setBody(
                  "[{\"fileName\":\"a.nex\",\"isValid\":true,"
                      + "\"trees\":[{\"index\":0,\"labelledNodeCount\":42}]}]"));
      Assert.assertEquals(
          OptionalLong.of(42), PhylogenyRuns.labelledNodeCount("dataset", registry(server)));
    }
  }

  @Test
  public void failedLabelledNodeCountIsEmptyTest() throws IOException {
    try (MockWebServer server = new MockWebServer()) {
      server.enqueue(new MockResponse().setResponseCode(500));
      Assert.assertEquals(
          OptionalLong.empty(), PhylogenyRuns.labelledNodeCount("dataset", registry(server)));
    }
  }

  /** The registry of the server, without retries */
  private static WsConfig registry(MockWebServer server) {
    RetryConfig retry = new RetryConfig();
    retry.setMaxAttempts(1);
    WsConfig registry = new WsConfig();
    registry.setWsUrl(server.url("/").toString());
    registry.setRetryConfig(retry);
    return registry;
  }
}
