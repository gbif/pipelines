package org.gbif.pipelines.core.interpreters.core;

import java.time.Instant;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.gbif.pipelines.core.parsers.vocabulary.VocabularyService;
import org.gbif.pipelines.io.avro.EventCoreRecord;
import org.gbif.pipelines.io.avro.ExtendedRecord;

/** Interprets the core fields of an event. */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class EventCoreInterpreter {

  /** Interprets all the fields of an {@link EventCoreRecord}, except its lineage. */
  public static EventCoreRecord interpret(
      ExtendedRecord source, VocabularyService vocabularyService) {
    EventCoreRecord r =
        EventCoreRecord.newBuilder()
            .setId(source.getId())
            .setCreated(Instant.now().toEpochMilli())
            .build();

    VocabularyInterpreter.interpretEventType(vocabularyService).accept(source, r);

    CoreInterpreter.interpretReferences(source, r, r::setReferences);
    CoreInterpreter.interpretSampleSizeUnit(source, r::setSampleSizeUnit);
    CoreInterpreter.interpretSampleSizeValue(source, r::setSampleSizeValue);
    CoreInterpreter.interpretLicense(source, r::setLicense);
    CoreInterpreter.interpretDatasetID(source, r::setDatasetID);
    CoreInterpreter.interpretDatasetName(source, r::setDatasetName);
    CoreInterpreter.interpretSamplingProtocol(source, r::setSamplingProtocol);
    CoreInterpreter.interpretParentEventID(r::setParentEventID).accept(source, r);
    CoreInterpreter.interpretLocationID(source, r::setLocationID);
    CoreInterpreter.interpretProjectID(source, r::setProjectID);
    CoreInterpreter.interpretProjectTitle(source, r::setProjectTitle);
    CoreInterpreter.interpretFundingAttribution(source, r::setFundingAttribution);
    CoreInterpreter.interpretFundingAttributionID(source, r::setFundingAttributionID);

    return r;
  }
}
