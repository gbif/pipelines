package org.gbif.pipelines.core.ws.metadata;

import com.google.common.annotations.VisibleForTesting;
import io.github.resilience4j.retry.Retry;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.xml.ws.WebServiceException;
import okhttp3.ResponseBody;
import org.gbif.pipelines.core.config.model.ContentConfig;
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

  private final MetadataServiceFactory rest;
  private final ContentService contentService;
  private final Retry retry;

  @VisibleForTesting
  protected MetadataServiceClient() {
    this.rest = null;
    this.contentService = null;
    this.retry = null;
  }

  private MetadataServiceClient(WsConfig wsConfig, ContentConfig contentConfig) {
    this.rest = MetadataServiceFactory.getInstance(wsConfig);
    this.retry = RetryFactory.create(wsConfig.getRetryConfig(), "RegistryApiCall");
    this.contentService =
        Optional.ofNullable(contentConfig)
            .map(x -> ContentServiceFactory.getInstance(x.getEsHosts()).getService())
            .orElse(null);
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
    Call<List<Network>> call = rest.getService().getNetworks(datasetId);
    return performCall(call);
  }

  /**
   * requests https://api.gbif.org/v1/organization/{organisationId}
   *
   * @return organisation info for provided organisation id
   */
  public Organization getOrganization(String organizationId) {
    Objects.requireNonNull(organizationId);
    Call<Organization> call = rest.getService().getOrganization(organizationId);
    return performCall(call);
  }

  public Installation getInstallation(String installationKey) {
    Objects.requireNonNull(installationKey);
    Call<Installation> call = rest.getService().getInstallation(installationKey);
    return performCall(call);
  }

  /**
   * requests http://api.gbif.org/v1/dataset/{datasetId}
   *
   * @return dataset info for provided datasetId
   */
  public Dataset getDataset(String datasetId) {
    Objects.requireNonNull(datasetId);
    Call<Dataset> call = rest.getService().getDataset(datasetId);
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
    Call<List<PhylogenyFile>> call = rest.getService().getPhylogenyFiles(datasetKey);
    try {
      List<PhylogenyFile> files = performCall(call);
      return Optional.of(files == null ? Collections.emptyList() : files);
    } catch (HttpException e) {
      if (e.code() == HttpURLConnection.HTTP_NOT_FOUND) {
        return Optional.empty();
      }
      throw e;
    }
  }

  /**
   * requests https://api.gbif.org/v1/experimental/dataset/{datasetKey}/phylogeny/{fileName}
   *
   * @return raw content of the tree file (Newick or Nexus)
   */
  public String getPhylogenyFileContent(String datasetKey, String fileName) {
    Objects.requireNonNull(datasetKey);
    Objects.requireNonNull(fileName);
    Call<ResponseBody> call = rest.getService().getPhylogenyFile(datasetKey, fileName);
    try (ResponseBody body = performCall(call)) {
      // retrofit returns no body for 204/205
      return body == null ? "" : body.string();
    } catch (IOException e) {
      throw new WebServiceException(
          "Error reading phylogeny file " + fileName + " of dataset " + datasetKey, e);
    }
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
    return Retry.decorateFunction(
            retry,
            (Call<T> call) -> {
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
            })
        .apply(serviceCall);
  }
}
