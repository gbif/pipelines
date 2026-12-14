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
package org.gbif.pipelines.spark.util;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.graalvm.polyglot.TypeLiteral;
import org.graalvm.polyglot.Value;

/**
 * Helpers to read members of a JavaScript object ({@link Value}) as plain Java values.
 *
 * <ul>
 *   <li>A member that doesn't exist is returned by {@link Value#getMember} as Java {@code null},
 *       while JS {@code null}/{@code undefined} is a {@link Value} with {@code isNull() == true}.
 *       Both are treated as missing here.
 *   <li>{@code Value.as(List/Map)} returns live views backed by the JS context, which throw once
 *       the context is closed, so lists and maps are always copied.
 *   <li>Numbers are converted with {@code asInt()}/{@code asLong()}/{@code asDouble()}, which fail
 *       if the value doesn't fit (e.g. {@code 1.5} as an int).
 * </ul>
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class JsValues {

  private static final TypeLiteral<List<String>> STRING_LIST = new TypeLiteral<>() {};
  private static final TypeLiteral<Map<String, String>> STRING_MAP = new TypeLiteral<>() {};

  /** Returns the member, or null if it doesn't exist or is JS null/undefined. */
  public static Value member(Value object, String name) {
    Value v = object == null || object.isNull() ? null : object.getMember(name);
    return v == null || v.isNull() ? null : v;
  }

  public static String string(Value object, String name) {
    Value v = member(object, name);
    return v == null ? null : v.asString();
  }

  public static int intValue(Value object, String name) {
    Value v = member(object, name);
    return v == null ? 0 : v.asInt();
  }

  public static boolean bool(Value object, String name) {
    Value v = member(object, name);
    return v != null && v.asBoolean();
  }

  /** Copies a JS array of strings into a Java list (empty if missing). */
  public static List<String> stringList(Value object, String name) {
    Value v = member(object, name);
    return v == null ? new ArrayList<>() : new ArrayList<>(v.as(STRING_LIST));
  }

  /** Copies a JS object with string (or null) values into a Java map (empty if missing). */
  public static Map<String, String> stringMap(Value object, String name) {
    Value v = member(object, name);
    return v == null ? new HashMap<>() : new HashMap<>(v.as(STRING_MAP));
  }
}
