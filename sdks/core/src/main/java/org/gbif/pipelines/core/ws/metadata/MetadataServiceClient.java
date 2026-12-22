package org.gbif.pipelines.core.ws.metadata;

import com.google.common.annotations.VisibleForTesting;
import io.github.resilience4j.retry.Retry;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.xml.ws.WebServiceException;
import okhttp3.ResponseBody;
import org.gbif.pipelines.core.config.model.ContentConfig;
import org.gbif.pipelines.core.config.model.RetryConfig;
import org.gbif.pipelines.core.config.model.WsConfig;
import org.gbif.pipelines.core.factory.RetryFactory;
import org.gbif.pipelines.core.ws.metadata.contentful.ContentService;
import org.gbif.pipelines.core.ws.metadata.contentful.ContentServiceFactory;
import org.gbif.pipelines.core.ws.metadata.response.Dataset;
import org.gbif.pipelines.core.ws.metadata.response.Installation;
import org.gbif.pipelines.core.ws.metadata.response.Network;
import org.gbif.pipelines.core.ws.metadata.response.Organization;
import org.gbif.pipelines.core.ws.metadata.response.PhylogenyFile;
import org.gbif.pipelines.core.ws.metadata.response.Project;
import retrofit2.Call;
import retrofit2.HttpException;
import retrofit2.Response;

/** rest client for getting gbif internal api responses */
public class MetadataServiceClient {

  /** Not in {@link HttpURLConnection} */
  private static final int TOO_MANY_REQUESTS = 429;

  private final MetadataService service;
  private final ContentService contentService;
  private final Retry retry;

  /**
   * Retries the phylogeny calls on transient errors, reading the body included, see {@link
   * #isTransient}. A failed phylogeny call fails the run, so a short outage shouldn't.
   */
  private final Retry phylogenyRetry;

  @VisibleForTesting
  protected MetadataServiceClient() {
    this.service = null;
    this.contentService = null;
    this.retry = null;
    this.phylogenyRetry = null;
  }

  @VisibleForTesting
  MetadataServiceClient(MetadataService service, RetryConfig retryConfig) {
    this(service, retryConfig, null);
  }

  private MetadataServiceClient(
      MetadataService service, RetryConfig retryConfig, ContentService contentService) {
    this.service = service;
    this.contentService = contentService;
    this.retry = RetryFactory.create(retryConfig, "RegistryApiCall");
    this.phylogenyRetry =
        RetryFactory.create(
            retryConfig, "RegistryPhylogenyCall", MetadataServiceClient::isTransient);
  }

  private MetadataServiceClient(WsConfig wsConfig, ContentConfig contentConfig) {
    this(
        MetadataServiceFactory.getInstance(wsConfig).getService(),
        wsConfig.getRetryConfig(),
        Optional.ofNullable(contentConfig)
            .map(x -> ContentServiceFactory.getInstance(x.getEsHosts()).getService())
            .orElse(null));
  }

  public static MetadataServiceClient create(WsConfig wsConfig) {
    Objects.requireNonNull(wsConfig, "WS config is required");
    return new MetadataServiceClient(wsConfig, null);
  }

  public static MetadataServiceClient create(WsConfig wsConfig, ContentConfig contentConfig) {
    Objects.requireNonNull(wsConfig, "WS config is required");
    return new MetadataServiceClient(wsConfig, contentConfig);
  }

  /** Release ES content client */
  public void close() {
    if (contentService != null) {
      contentService.close();
    }
  }

  /**
   * requests https://api.gbif.org/v1/dataset/{datasetId}/networks
   *
   * @return array of networks for provided datasetId
   */
  public List<Network> getNetworkFromDataset(String datasetId) {
    Objects.requireNonNull(datasetId);
    Call<List<Network>> call = service.getNetworks(datasetId);
    return performCall(call);
  }

  /**
   * requests https://api.gbif.org/v1/organization/{organisationId}
   *
   * @return organisation info for provided organisation id
   */
  public Organization getOrganization(String organizationId) {
    Objects.requireNonNull(organizationId);
    Call<Organization> call = service.getOrganization(organizationId);
    return performCall(call);
  }

  public Installation getInstallation(String installationKey) {
    Objects.requireNonNull(installationKey);
    Call<Installation> call = service.getInstallation(installationKey);
    return performCall(call);
  }

  /**
   * requests http://api.gbif.org/v1/dataset/{datasetId}
   *
   * @return dataset info for provided datasetId
   */
  public Dataset getDataset(String datasetId) {
    Objects.requireNonNull(datasetId);
    Call<Dataset> call = service.getDataset(datasetId);
    Dataset dataset = performCall(call);
    // Has Contentful Elastic being configured?
    if (Objects.nonNull(contentService)) {
      getContentProjectData(dataset).ifPresent(dataset::setProject);
    }
    return dataset;
  }

  /**
   * requests https://api.gbif.org/v1/experimental/dataset/{datasetKey}/phylogeny
   *
   * @return phylogenetic tree files published with the dataset, an empty list if there are none, or
   *     empty if the registry has no archive of the dataset (404), so it's unknown
   */
  public Optional<List<PhylogenyFile>> getPhylogenyFiles(String datasetKey) {
    Objects.requireNonNull(datasetKey);
    Call<List<PhylogenyFile>> call = service.getPhylogenyFiles(datasetKey);
    try {
      return Optional.of(phylogenyRetry.executeSupplier(() -> phylogenyFiles(call)));
    } catch (HttpException e) {
      if (e.code() == HttpURLConnection.HTTP_NOT_FOUND) {
        return Optional.empty();
      }
      throw e;
    }
  }

  /**
   * Labelled nodes of the trees the registry lists for a dataset, the labels the trees step links
   * to occurrences or matches, to tell how big building them is. All the nodes of a tree if the
   * registry doesn't report its labelled ones. A lower bound for files with more trees than the
   * registry lists. 0 if the dataset has no trees, or the registry has no archive of it.
   */
  public long getPhylogenyLabelledNodeCount(String datasetKey) {
    return getPhylogenyFiles(datasetKey).orElse(List.of()).stream()
        .filter(file -> file.getTrees() != null)
        .flatMap(file -> file.getTrees().stream())
        .map(PhylogenyFile.Tree::labelledOrAllNodeCount)
        .filter(Objects::nonNull)
        .mapToLong(Integer::longValue)
        .sum();
  }

  /**
   * requests https://api.gbif.org/v1/experimental/dataset/{datasetKey}/phylogeny/{fileName}
   *
   * @return raw content of the tree file (Newick or Nexus)
   */
  public String getPhylogenyFileContent(String datasetKey, String fileName) {
    Objects.requireNonNull(datasetKey);
    Objects.requireNonNull(fileName);
    Call<ResponseBody> call = service.getPhylogenyFile(datasetKey, fileName);
    // the body is read inside the retry, a connection can drop while reading it
    return phylogenyRetry.executeSupplier(() -> executeAndRead(call));
  }

  /** Gets Contentful data. */
  private Optional<Project> getContentProjectData(Dataset dataset) {
    if (Objects.nonNull(dataset.getProject())
        && Objects.nonNull(dataset.getProject().getIdentifier())) {
      return Optional.ofNullable(
          Retry.decorateFunction(
                  retry,
                  (Dataset d) -> {
                    try {
                      return contentService.getProject(d.getProject().getIdentifier());
                    } catch (Exception e) {
                      throw new WebServiceException(
                          "Error getting content data for dataset " + d, e);
                    }
                  })
              .apply(dataset));
    }
    return Optional.empty();
  }

  /** executes request and handles response and errors. */
  private <T> T performCall(Call<T> serviceCall) {
    return retry.executeSupplier(() -> execute(serviceCall));
  }

  /** Executes the request once, an error response is an {@link HttpException} */
  private static <T> T execute(Call<T> call) {
    try {
      Response<T> execute = call.clone().execute();
      if (execute.isSuccessful()) {
        return execute.body();
      } else {
        throw new HttpException(execute);
      }
    } catch (IOException e) {
      throw new WebServiceException("Error making request " + call.request(), e);
    }
  }

  /**
   * The listing, once. A missing body (204, or JSON null) isn't taken as no trees, which would
   * delete the dataset's trees: it's an error, retried as a transient one. No trees is an empty
   * array.
   */
  private static List<PhylogenyFile> phylogenyFiles(Call<List<PhylogenyFile>> call) {
    List<PhylogenyFile> files = execute(call);
    if (files == null) {
      throw new WebServiceException("Empty response to " + call.request());
    }
    return files;
  }

  /** Executes the request once and reads its body */
  private static String executeAndRead(Call<ResponseBody> call) {
    try (ResponseBody body = execute(call)) {
      // retrofit returns no body for 204/205
      return body == null ? "" : body.string();
    } catch (IOException e) {
      throw new WebServiceException("Error reading the response of " + call.request(), e);
    }
  }

  /**
   * Worth retrying: a connection or read error, a response that can't be parsed (the converter's
   * JsonParseException is an IOException, wrapped by {@link #execute}), a 5xx, a timeout (408) or
   * too many requests (429). Other 4xx responses aren't.
   */
  static boolean isTransient(Throwable e) {
    return e instanceof WebServiceException
        || (e instanceof HttpException http && isTransient(http.code()));
  }

  private static boolean isTransient(int httpCode) {
    return httpCode >= 500
        || httpCode == HttpURLConnection.HTTP_CLIENT_TIMEOUT
        || httpCode == TOO_MANY_REQUESTS;
  }
}
