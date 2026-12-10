package org.gbif.pipelines.coordinator.worker;

import org.gbif.common.messaging.api.messages.PipelineBasedMessage;

/**
 * What one step does around its pipeline, the same however the pipeline runs. It knows nothing
 * about messaging, validator-ws or the legacy step chain, nor which step it is or where it runs:
 * the coordinator mode binds it to a step type and a {@link StepRunner}, so validation and
 * ingestion can share a worker. {@link StepRequestListener} calls, in order: {@link #prepare}, the
 * runner, {@link #afterRun} and {@link #result}. An exception in any of them fails the step.
 *
 * @param <I> the postal message the step request arrives as
 */
public interface StepWorker<I extends PipelineBasedMessage> {

  /** The message class of the step request. */
  Class<I> messageClass();

  /** Before the runner, for example to read the data shape from the step's input. */
  default void prepare(I message, WorkerContext context) throws Exception {}

  /** After a successful run, for example to check its output or clean up earlier attempts. */
  default void afterRun(I message, WorkerContext context) throws Exception {}

  /** The outputs for later steps and the reports of a successful run. */
  default StepResult result(I message, WorkerContext context) throws Exception {
    return StepResult.none();
  }
}
