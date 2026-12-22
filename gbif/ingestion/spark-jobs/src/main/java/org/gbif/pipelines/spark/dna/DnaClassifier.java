package org.gbif.pipelines.spark.dna;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import org.gbif.dna.lookup.SequenceHits;
import org.gbif.pipelines.core.pojo.DnaClassification;

/**
 * Classifies an occurrence from the vsearch hits of its sequences.
 *
 * <p>The pipeline creates the classifier on the driver once per run and Spark sends it to the
 * tasks, so it is serializable. Each task gets its own copy and closes it when it ends, so
 * implementations don't need to be thread-safe, and they create what isn't serializable, like a
 * script engine, the first time they classify.
 */
public interface DnaClassifier extends AutoCloseable, Serializable {

  /**
   * @param occurrence the occurrence, with its valid sequences only
   * @param context extra information for the classification
   * @param vsearchHits the vsearch hits of the sequences of the occurrence that have been searched
   * @return the classification, or null if there is none
   */
  DnaClassification classify(
      DnaOccurrence occurrence, Map<String, Object> context, List<SequenceHits> vsearchHits);

  @Override
  void close();

  /**
   * The classifier used by the pipelines. It reads its script when it is created, so a run creates
   * it once and a changed script, e.g. in a shared directory, is used from the next run on.
   */
  static DnaClassifier create() {
    return JsScriptDnaClassifier.create();
  }
}
