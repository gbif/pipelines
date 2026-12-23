/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.gbif.pipelines.transform;

import java.io.Serializable;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.interpreters.core.LocationInterpreter;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeRequest;
import org.gbif.pipelines.core.parsers.location.geocode.GeocodeResponse;
import org.gbif.pipelines.io.avro.ExtendedRecord;
import org.gbif.pipelines.io.avro.LocationRecord;
import org.gbif.pipelines.io.avro.MetadataRecord;
import org.gbif.pipelines.transform.factory.GeocodeKVSFactory;

@Slf4j
public class LocationTransform implements Serializable {

  private final PipelinesConfig config;

  private LocationTransform(PipelinesConfig config) {
    this.config = config;
  }

  public static LocationTransform create(PipelinesConfig config) {
    return new LocationTransform(config);
  }

  public LocationRecord convert(ExtendedRecord source, MetadataRecord mdr) {
    return convert(source, mdr, GeocodeKVSFactory.getGeocoder(config));
  }

  public LocationRecord convert(
      ExtendedRecord source,
      MetadataRecord mdr,
      Function<GeocodeRequest, GeocodeResponse> geocoder) {
    if (source == null || source.getCoreTerms() == null || source.getCoreTerms().isEmpty()) {
      throw new IllegalArgumentException("ExtendedRecord is null or has null/empty core terms");
    }
    return LocationInterpreter.interpret(source, mdr, geocoder);
  }
}
