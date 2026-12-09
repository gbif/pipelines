package org.gbif.pipelines.coordinator.worker;

import org.gbif.common.messaging.api.messages.PipelineBasedMessage;

/**
 * Runs a step's pipeline, in this process or on the cluster. The coordinator mode picks the runner
 * and gives it what it needs, such as a Spark session; the {@link StepWorker} holds what is the
 * same for every runner.
 *
 * @param <I> the postal message the step request arrives as
 */
public interface StepRunner<I extends PipelineBasedMessage> {

  /** Runs the pipeline. An exception fails the step, with the exception as its diagnostic. */
  void run(I message, WorkerContext context) throws Exception;
}
