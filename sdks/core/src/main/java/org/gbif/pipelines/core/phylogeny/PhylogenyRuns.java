package org.gbif.pipelines.core.phylogeny;

import java.util.Locale;
import java.util.OptionalLong;
import java.util.Set;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.gbif.pipelines.core.config.model.WsConfig;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;

/**
 * Sizing of a run that only builds the phylogenetic trees of a dataset, shared by the balancer,
 * which picks its runner, and the spark-coordinator, which picks its resources: the trees are built
 * on the driver, so a dataset with few records and big trees needs the resources of a big one.
 */
@Slf4j
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PhylogenyRuns {

  /** The interpret type of a run that only builds the trees, OccurrenceInterpretType.PHYLOGENY */
  public static final String PHYLOGENY = "PHYLOGENY";

  /**
   * Whether the run only builds the trees: a single interpret type, PHYLOGENY in any case and with
   * spaces around, as OccurrenceInterpretType.fromString reads it in the pipeline.
   */
  public static boolean isOnlyPhylogeny(Set<String> interpretTypes) {
    return interpretTypes != null
        && interpretTypes.size() == 1
        && interpretTypes.stream()
            .allMatch(
                type -> type != null && PHYLOGENY.equals(type.trim().toUpperCase(Locale.ROOT)));
  }

  /**
   * The labelled nodes of the dataset's trees, see {@code
   * MetadataServiceClient#getPhylogenyLabelledNodeCount}, or empty if they can't be counted, e.g.
   * the registry can't be reached; the caller then keeps its sizing by records. 0 when the registry
   * has no trees or doesn't know the dataset (404), e.g. a wrong URL.
   */
  public static OptionalLong labelledNodeCount(String datasetKey, WsConfig registry) {
    String registryUrl = registry.getWsUrl();
    try {
      long nodes = MetadataServiceClient.create(registry).getPhylogenyLabelledNodeCount(datasetKey);
      log.info(
          "DatasetID: {}, PHYLOGENY run, phylogenetic tree labelled nodes: {} (from {})",
          datasetKey,
          nodes,
          registryUrl);
      return OptionalLong.of(nodes);
    } catch (RuntimeException e) {
      log.warn(
          "DatasetID: {}, PHYLOGENY run, can't get its phylogenetic trees from {}",
          datasetKey,
          registryUrl,
          e);
      return OptionalLong.empty();
    }
  }
}
