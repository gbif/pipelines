package org.gbif.pipelines.transform;

import java.io.Serializable;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.interpreters.core.DefaultValuesInterpreter;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;

@Slf4j
@Builder
public class DefaultValuesTransform implements Serializable {

  private PipelinesConfig config;
  private MetadataRecord metadata;

  private DefaultValuesTransform(PipelinesConfig config, MetadataRecord metadata) {
    this.config = config;
    this.metadata = metadata;
  }

  public static DefaultValuesTransform create(PipelinesConfig config, MetadataRecord metadata) {
    return new DefaultValuesTransform(config, metadata);
  }

  public ExtendedRecord convert(ExtendedRecord source) {
    return DefaultValuesInterpreter.interpret(source, metadata);
  }
}
