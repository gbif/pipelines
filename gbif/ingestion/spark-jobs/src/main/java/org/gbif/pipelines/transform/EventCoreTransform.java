package org.gbif.pipelines.transform;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.interpreters.core.EventCoreInterpreter;
import org.gbif.pipelines.core.interpreters.core.VocabularyInterpreter;
import org.gbif.pipelines.io.avro.EventCoreRecord;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.transform.factory.VocabularyServiceFactory;

public class EventCoreTransform implements Serializable {

  private final PipelinesConfig config;

  private EventCoreTransform(PipelinesConfig config) {
    this.config = config;
  }

  public static EventCoreTransform create(PipelinesConfig config) {
    return new EventCoreTransform(config);
  }

  public EventCoreRecord convert(
      ExtendedRecord source, Map<String, Map<String, String>> erWithParents) {
    if (source == null || source.getCoreTerms().isEmpty()) {
      throw new IllegalArgumentException("ExtendedRecord is null or empty");
    }

    return EventCoreInterpreter.interpret(source, VocabularyServiceFactory.getInstance(config));
  }

  public EventCoreRecord convertEventTypeOnly(
      ExtendedRecord source, Map<String, Map<String, String>> erWithParents) {
    if (source == null || source.getCoreTerms().isEmpty()) {
      throw new IllegalArgumentException("ExtendedRecord is null or empty");
    }

    var vocabularyService = VocabularyServiceFactory.getInstance(config);

    EventCoreRecord r =
        EventCoreRecord.newBuilder()
            .setId(source.getId())
            .setCreated(Instant.now().toEpochMilli())
            .build();

    VocabularyInterpreter.interpretEventType(vocabularyService).accept(source, r);

    return r;
  }
}
