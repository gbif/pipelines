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
import org.gbif.pipelines.core.config.model.PipelinesConfig;
import org.gbif.pipelines.core.interpreters.core.*;
import org.gbif.pipelines.io.avro.*;
import org.gbif.pipelines.transform.factory.VocabularyServiceFactory;

/** */
public class BasicTransform implements Serializable {

  private final PipelinesConfig config;

  private BasicTransform(PipelinesConfig config) {
    this.config = config;
  }

  public static BasicTransform create(PipelinesConfig config) {
    return new BasicTransform(config);
  }

  public BasicRecord convert(ExtendedRecord source) {
    if (source == null || source.getCoreTerms().isEmpty()) {
      throw new IllegalArgumentException("ExtendedRecord is null or empty");
    }

    return BasicInterpreter.interpret(source, VocabularyServiceFactory.getInstance(config));
  }
}
