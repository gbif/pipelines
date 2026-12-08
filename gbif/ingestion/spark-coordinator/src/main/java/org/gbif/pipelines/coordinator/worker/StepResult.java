package org.gbif.pipelines.coordinator.worker;

import java.util.List;
import java.util.Map;
import org.gbif.orchestrator.api.step.Report;

/** What a successful step reports besides its outcome: outputs for later steps, and reports. */
public record StepResult(Map<String, String> outputs, List<Report> reports) {

  public StepResult {
    outputs = outputs == null ? Map.of() : Map.copyOf(outputs);
    reports = reports == null ? List.of() : List.copyOf(reports);
  }

  public static StepResult none() {
    return new StepResult(Map.of(), List.of());
  }
}
