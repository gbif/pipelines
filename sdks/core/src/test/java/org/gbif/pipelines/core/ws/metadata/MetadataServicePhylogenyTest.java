package org.gbif.pipelines.core.ws.metadata;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import javax.xml.ws.WebServiceException;
import okhttp3.ResponseBody;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.gbif.pipelines.core.config.model.RetryConfig;
import org.gbif.pipelines.core.ws.metadata.response.PhylogenyFile;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import retrofit2.HttpException;
import retrofit2.Response;
import retrofit2.Retrofit;
import retrofit2.converter.jackson.JacksonConverterFactory;

/**
 * Tests the phylogeny endpoints of {@link MetadataService}. The service is built directly because
 * {@link MetadataServiceFactory} is a JVM-wide singleton.
 */
public class MetadataServicePhylogenyTest {

  private static final String DATASET_KEY = "3a1ca64a-e5bd-49a1-abe1-9af509c1143d";

  private MockWebServer server;
  private MetadataService service;

  @Before
  public void setUp() throws IOException {
    server = new MockWebServer();
    server.start();
    service =
        new Retrofit.Builder()
            .baseUrl(server.url("/"))
            .addConverterFactory(JacksonConverterFactory.create())
            .build()
            .create(MetadataService.class);
  }

  @After
  public void tearDown() throws IOException {
    server.shutdown();
  }

  @Test
  public void getPhylogenyFilesTest() throws Exception {
    server.enqueue(
        new MockResponse()
            .setHeader("Content-Type", "application/json")
            .setBody(
                "[{\"fileName\":\"global_tree_renamed.nex\",\"size\":1173495,\"format\":\"NEXUS\","
                    + "\"error\":\"failed to parse number\",\"trees\":[],"
                    + "\"treesTruncated\":false,\"isValid\":false},"
                    + "{\"fileName\":\"tree.nwk\",\"size\":10,\"format\":\"NEWICK\","
                    + "\"trees\":[],\"treesTruncated\":true,\"isValid\":true}]"));

    List<PhylogenyFile> files = service.getPhylogenyFiles(DATASET_KEY).execute().body();

    RecordedRequest request = server.takeRequest();
    Assert.assertEquals(
        "/v1/experimental/dataset/" + DATASET_KEY + "/phylogeny", request.getPath());

    Assert.assertNotNull(files);
    Assert.assertEquals(2, files.size());
    PhylogenyFile nexus = files.get(0);
    Assert.assertEquals("global_tree_renamed.nex", nexus.getFileName());
    Assert.assertEquals(Long.valueOf(1173495), nexus.getSize());
    Assert.assertEquals("NEXUS", nexus.getFormat());
    Assert.assertEquals("failed to parse number", nexus.getError());
    Assert.assertFalse(nexus.isValid());
    Assert.assertFalse(nexus.isTreesTruncated());
    Assert.assertTrue(files.get(1).isValid());
    Assert.assertTrue(files.get(1).isTreesTruncated());
  }

  @Test
  public void getPhylogenyFileTest() throws Exception {
    server.enqueue(new MockResponse().setBody("(A:0.1,B:0.2);"));

    try (ResponseBody body =
        service.getPhylogenyFile(DATASET_KEY, "my tree.nwk").execute().body()) {
      Assert.assertNotNull(body);
      Assert.assertEquals("(A:0.1,B:0.2);", body.string());
    }

    // the file name is path-encoded
    Assert.assertEquals(
        "/v1/experimental/dataset/" + DATASET_KEY + "/phylogeny/my%20tree.nwk",
        server.takeRequest().getPath());
  }

  @Test
  public void serverErrorsAreRetriedTest() {
    server.enqueue(new MockResponse().setResponseCode(503));
    server.enqueue(new MockResponse().setBody("(A:0.1,B:0.2);"));
    server.enqueue(new MockResponse().setResponseCode(502));
    server.enqueue(new MockResponse().setHeader("Content-Type", "application/json").setBody("[]"));

    Assert.assertEquals("(A:0.1,B:0.2);", client().getPhylogenyFileContent(DATASET_KEY, "a.nwk"));
    Assert.assertEquals(Optional.of(List.of()), client().getPhylogenyFiles(DATASET_KEY));
    Assert.assertEquals(4, server.getRequestCount());
  }

  @Test
  public void timeoutsRateLimitsAndMalformedResponsesAreRetriedTest() {
    server.enqueue(new MockResponse().setResponseCode(429));
    server.enqueue(new MockResponse().setResponseCode(408));
    server.enqueue(new MockResponse().setBody("(A:0.1,B:0.2);"));
    // a listing cut short
    server.enqueue(new MockResponse().setHeader("Content-Type", "application/json").setBody("[{"));
    server.enqueue(new MockResponse().setHeader("Content-Type", "application/json").setBody("[]"));

    Assert.assertEquals("(A:0.1,B:0.2);", client().getPhylogenyFileContent(DATASET_KEY, "a.nwk"));
    Assert.assertEquals(Optional.of(List.of()), client().getPhylogenyFiles(DATASET_KEY));
    Assert.assertEquals(5, server.getRequestCount());
  }

  @Test
  public void missingListingIsAnErrorTest() {
    // no body isn't no trees, which would delete the dataset's trees
    server.enqueue(new MockResponse().setResponseCode(204));
    server.enqueue(new MockResponse().setHeader("Content-Type", "application/json").setBody("[]"));
    for (int i = 0; i < 3; i++) {
      server.enqueue(new MockResponse().setResponseCode(204));
    }

    // retried
    Assert.assertEquals(Optional.of(List.of()), client().getPhylogenyFiles(DATASET_KEY));
    // and an error if it keeps happening
    Assert.assertThrows(WebServiceException.class, () -> client().getPhylogenyFiles(DATASET_KEY));
    Assert.assertEquals(5, server.getRequestCount());
  }

  @Test
  public void persistentServerErrorFailsTest() {
    for (int i = 0; i < 3; i++) {
      server.enqueue(new MockResponse().setResponseCode(503));
    }

    HttpException e =
        Assert.assertThrows(
            HttpException.class, () -> client().getPhylogenyFileContent(DATASET_KEY, "a.nwk"));

    Assert.assertEquals(503, e.code());
    // as many as the configured attempts
    Assert.assertEquals(3, server.getRequestCount());
  }

  @Test
  public void clientErrorsAreNotRetriedTest() {
    server.enqueue(new MockResponse().setResponseCode(404));
    server.enqueue(new MockResponse().setResponseCode(404));

    Assert.assertThrows(
        HttpException.class, () -> client().getPhylogenyFileContent(DATASET_KEY, "nope.nex"));
    // a listing 404 means the registry has no archive of the dataset
    Assert.assertEquals(Optional.empty(), client().getPhylogenyFiles(DATASET_KEY));
    Assert.assertEquals(2, server.getRequestCount());
  }

  @Test
  public void getPhylogenyLabelledNodeCountTest() {
    server.enqueue(
        new MockResponse()
            .setHeader("Content-Type", "application/json")
            .setBody(
                "[{\"fileName\":\"a.nex\",\"isValid\":true,\"trees\":["
                    + "{\"index\":0,\"nodeCount\":19046,\"labelledNodeCount\":9524},"
                    // from a registry that doesn't report the labelled nodes, all of them
                    + "{\"index\":1,\"nodeCount\":4}]},"
                    + "{\"fileName\":\"b.tre\",\"isValid\":true,"
                    + "\"trees\":[{\"index\":0,\"nodeCount\":2725682,\"labelledNodeCount\":2725682}]},"
                    // not valid, no trees
                    + "{\"fileName\":\"c.nwk\",\"isValid\":false,\"trees\":[]},"
                    + "{\"fileName\":\"d.nwk\",\"isValid\":false}]"));
    Assert.assertEquals(9524 + 4 + 2725682, client().getPhylogenyLabelledNodeCount(DATASET_KEY));

    // no archive
    server.enqueue(new MockResponse().setResponseCode(404));
    Assert.assertEquals(0, client().getPhylogenyLabelledNodeCount(DATASET_KEY));
  }

  /** A client of the mock server, 3 attempts with no wait */
  private MetadataServiceClient client() {
    RetryConfig retryConfig = new RetryConfig();
    retryConfig.setMaxAttempts(3);
    retryConfig.setInitialIntervalMillis(1L);
    return new MetadataServiceClient(service, retryConfig);
  }

  @Test
  public void getMissingPhylogenyFileTest() throws Exception {
    server.enqueue(new MockResponse().setResponseCode(404));

    Response<ResponseBody> response = service.getPhylogenyFile(DATASET_KEY, "nope.nex").execute();

    Assert.assertEquals(404, response.code());
  }
}
