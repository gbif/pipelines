package org.gbif.validator.persistence.mapper;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import org.gbif.api.jackson.LicenseSerde.LicenseJsonDeserializer;
import org.gbif.api.model.registry.Dataset;
import org.gbif.api.vocabulary.License;

/** Json TypeHandler for the Dataset class. */
public class DatasetJsonTypeHandler extends JsonTypeHandler<Dataset> {

  public DatasetJsonTypeHandler(ObjectMapper mapper) {
    super(
        mapper
            .copy()
            .registerModule(
                new SimpleModule().addDeserializer(License.class, new LicenseJsonDeserializer())),
        Dataset.class);
  }
}
