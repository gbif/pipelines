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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

/**
 * Runs a function defined in a JavaScript file from the classpath using GraalJS.
 *
 * <p>A single {@link Engine} is shared per JVM so parsed sources are cached across contexts. A
 * {@link Context} is not thread-safe, so each instance must be used by one thread only (e.g. one
 * instance per Spark partition). Neither this class nor the returned {@link Value}s are
 * serializable, so create them inside Spark functions and never capture them in closures. Returned
 * values are only valid until {@link #close()} is called: convert them to Java types first.
 */
public final class JsRunner implements AutoCloseable {

  private static final String LANGUAGE = "js";

  private static final Map<String, Source> SOURCES = new ConcurrentHashMap<>();

  /** Lazily created so the engine is only started in JVMs that actually run JavaScript. */
  private static final class EngineHolder {
    private static final Engine ENGINE =
        Engine.newBuilder(LANGUAGE)
            // running on a stock JDK (no JIT for guest languages) is expected
            .option("engine.WarnInterpreterOnly", "false")
            .build();
  }

  private final Context context;
  private final Value function;

  private JsRunner(Source source, String functionName) {
    this.context = Context.newBuilder(LANGUAGE).engine(EngineHolder.ENGINE).build();
    try {
      context.eval(source);
      Value fn = context.getBindings(LANGUAGE).getMember(functionName);
      if (fn == null || !fn.canExecute()) {
        throw new IllegalArgumentException(
            "Function '" + functionName + "' not found in " + source.getName());
      }
      this.function = fn;
    } catch (RuntimeException e) {
      context.close();
      throw e;
    }
  }

  /**
   * Evaluates the script at the given classpath resource and looks up a top-level function.
   *
   * @param resource classpath resource, e.g. {@code /js/test.js}
   * @param functionName name of a top-level function defined in the script
   */
  public static JsRunner create(String resource, String functionName) {
    return new JsRunner(SOURCES.computeIfAbsent(resource, JsRunner::loadSource), functionName);
  }

  /** Calls the function with the given arguments. */
  public Value execute(Object... args) {
    return function.execute(args);
  }

  @Override
  public void close() {
    context.close();
  }

  private static Source loadSource(String resource) {
    URL url = JsRunner.class.getResource(resource);
    if (url == null) {
      throw new IllegalArgumentException("JavaScript resource not found: " + resource);
    }
    try {
      return Source.newBuilder(LANGUAGE, url).build();
    } catch (IOException e) {
      throw new UncheckedIOException("Unable to read JavaScript resource " + resource, e);
    }
  }
}
