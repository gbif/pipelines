package org.gbif.pipelines.spark.dna;

import java.util.List;
import java.util.Map;
import org.gbif.dna.lookup.SequenceHits;
import org.gbif.pipelines.core.pojo.DnaClassification;

/**
 * Classifies an occurrence from the vsearch hits of its sequences.
 *
 * <p>Implementations don't need to be thread-safe: the pipeline creates one per Spark partition and
 * closes it when the task ends.
 */
public interface DnaClassifier extends AutoCloseable {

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

  /** The classifier used by the pipelines. */
  static DnaClassifier create() {
    return JsScriptDnaClassifier.create();
  }
}
