package org.gbif.pipelines.coordinator;

import static org.gbif.pipelines.spark.ArgsConstants.OCCURRENCE_ID_VALID_ARG;
import static org.gbif.pipelines.spark.ArgsConstants.TRIPLET_VALID_ARG;
import static org.gbif.pipelines.util.DistributedUtil.getRecordsNumber;

import java.util.List;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.common.messaging.api.MessagePublisher;
import org.gbif.common.messaging.api.messages.PipelinesVerbatimMessage;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.ws.metadata.MetadataServiceClient;
import org.gbif.pipelines.spark.pojo.OccurrenceInterpretType;
import org.gbif.pipelines.util.CleanupUtil;
import org.gbif.pipelines.util.DistributedUtil;

@Slf4j
public class OccurrenceInterpretationDistributedCallback extends OccurrenceInterpretationCallback {

  public OccurrenceInterpretationDistributedCallback(
      PipelinesConfig pipelinesConfig, MessagePublisher publisher) {
    super(pipelinesConfig, publisher, null);
  }

  @Override
  protected void runPipeline(PipelinesVerbatimMessage message) throws Exception {

    DistributedUtil.runSparkDag(
        pipelinesConfig,
        message,
        "interpretation",
        pipelinesConfig.getAirflowConfig().interpretationDag,
        StepType.VERBATIM_TO_INTERPRETED,
        sizeNumber(message, getRecordsNumber(pipelinesConfig, message, fileSystem)),
        List.of(
            "--interpretTypes=" + String.join(",", message.getInterpretTypes()),
            TRIPLET_VALID_ARG + "=" + message.getValidationResult().isTripletValid(),
            OCCURRENCE_ID_VALID_ARG + "=" + message.getValidationResult().isOccurrenceIdValid()));

    // After a successful run, cleanup previous attempts
    CleanupUtil.cleanupPreviousOnSuccess(
        pipelinesConfig,
        fileSystem,
        message.getDatasetUuid().toString(),
        Set.of(message.getAttempt().toString()));
  }

  /**
   * The number the Spark resources are chosen by: the records, or for a run that only builds the
   * phylogenetic trees (PHYLOGENY interpret type), their labelled nodes if they are more. The trees
   * are built on the driver, so a dataset with few records and big trees needs the resources of a
   * big one, see the balancer's switch-phylogeny-labelled-nodes-number. A failure to get the trees
   * keeps the records.
   */
  private long sizeNumber(PipelinesVerbatimMessage message, long recordsNumber) {
    if (!onlyPhylogeny(message.getInterpretTypes())) {
      return recordsNumber;
    }
    String datasetKey = message.getDatasetUuid().toString();
    if (pipelinesConfig.isBypassRegistry()) {
      log.info(
          "DatasetID: {}, PHYLOGENY run, registry bypassed, resources by its {} records",
          datasetKey,
          recordsNumber);
      return recordsNumber;
    }
    String registryUrl = pipelinesConfig.getGbifApi().getWsUrl();
    try {
      long nodes =
          MetadataServiceClient.create(pipelinesConfig.getGbifApi())
              .getPhylogenyLabelledNodeCount(datasetKey);
      long size = Math.max(nodes, recordsNumber);
      // 0 nodes when the registry has no trees or doesn't know the dataset (404), e.g. a wrong URL
      log.info(
          "DatasetID: {}, PHYLOGENY run, phylogenetic tree labelled nodes: {} (from {}), records: {}, resources by {}",
          datasetKey,
          nodes,
          registryUrl,
          recordsNumber,
          size);
      return size;
    } catch (RuntimeException e) {
      log.warn(
          "DatasetID: {}, PHYLOGENY run, can't get its phylogenetic trees from {}, resources by its {} records",
          datasetKey,
          registryUrl,
          recordsNumber,
          e);
      return recordsNumber;
    }
  }

  /** Whether the run only builds the trees, as OccurrenceInterpretationPipeline reads its types */
  static boolean onlyPhylogeny(Set<String> interpretTypes) {
    return interpretTypes != null
        && interpretTypes.size() == 1
        && OccurrenceInterpretType.fromString(interpretTypes.iterator().next())
            .filter(OccurrenceInterpretType.PHYLOGENY::equals)
            .isPresent();
  }

  @Override
  protected boolean isStandalone() {
    return false;
  }
}
