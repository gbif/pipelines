package org.gbif.pipelines.coordinator.worker;

import java.util.List;
import org.gbif.api.model.pipelines.StepType;
import org.gbif.common.messaging.api.messages.DwcDpToVerbatimMessage;
import org.gbif.pipelines.util.DistributedUtil;

/**
 * Converts staged DwC-DP data to verbatim records on the cluster: the conversion runs as the
 * Airflow DAG configured as {@code airflowConfig.validatordwcDpToVerbatimDag}, not in this process.
 */
public class DwcDpToVerbatimDistributedRunner implements StepRunner<DwcDpToVerbatimMessage> {

  @Override
  public void run(DwcDpToVerbatimMessage message, WorkerContext context) throws Exception {
    long recordsNumber =
        DwcDpToVerbatimWorker.stageCounts(message, context).getOrDefault("COUNT_MAX", 0L);
    DistributedUtil.runSparkDag(
        context.config(),
        message,
        "validator-dwcdp-to-verbatim",
        context.config().getAirflowConfig().getValidatordwcDpToVerbatimDag(),
        // Only names the Spark application.
        StepType.DWCDP_TO_VERBATIM,
        recordsNumber,
        List.of(
            "--containsEvents=" + message.isContainsEvents(),
            "--containsOccurrences=" + message.isContainsOccurrences()));
  }
}
