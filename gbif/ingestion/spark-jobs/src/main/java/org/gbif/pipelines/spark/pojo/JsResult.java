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
package org.gbif.pipelines.spark.pojo;

import static org.gbif.pipelines.spark.util.JsValues.*;

import java.io.Serializable;
import java.util.List;
import java.util.Map;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.graalvm.polyglot.Value;

/** Java version of the object returned by {@code describeRecord} in {@code /js/test.js}. */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class JsResult implements Serializable {

  private String id;
  private String scientificName;
  private int coreTermsCount;
  private boolean hasCoordinates;
  private List<String> terms;
  private Map<String, String> location;

  /**
   * Copies the JS object into a new {@link JsResult}. Must be called before the JS context is
   * closed; the result doesn't depend on the context afterwards.
   */
  public static JsResult fromValue(Value value) {
    return JsResult.builder()
        .id(string(value, "id"))
        .scientificName(string(value, "scientificName"))
        .coreTermsCount(intValue(value, "coreTermsCount"))
        .hasCoordinates(bool(value, "hasCoordinates"))
        .terms(stringList(value, "terms"))
        .location(stringMap(value, "location"))
        .build();
  }
}
