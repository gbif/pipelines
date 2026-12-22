package org.gbif.pipelines.spark.dna;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serial;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.gbif.dna.lookup.SequenceHits;
import org.gbif.pipelines.core.pojo.DnaClassification;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Engine;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

/**
 * A {@link DnaClassifier} that runs a JavaScript script with GraalJS. The script defines a function
 * {@code classify(occurrence, context, vsearchHits)} that returns {@code {gbifID, classification}},
 * like the sequence classifier ws did. Only the classification is read: the caller already knows
 * the gbifID.
 *
 * <p>The arguments and the result cross into the script as JSON, so it sees plain JavaScript
 * objects, as it would in Node with {@code @gbif/dna-lookup}. The script has no access to the host:
 * no Java classes, files or network.
 *
 * <p>Holds the script and creates its Graal context the first time it classifies, so it can be
 * created on the driver and sent to the Spark tasks. Not thread-safe, like that context: each task
 * uses its own copy and closes it. The contexts of a JVM share one Graal engine, so a script is
 * parsed once per JVM and not once per task, and again only when its content changes.
 */
public class JsScriptDnaClassifier implements DnaClassifier {

  /** The script in the classpath used by default. */
  public static final String DEFAULT_SCRIPT = "dna/classify.js";

  static final String FUNCTION = "classify";

  // wraps the script function so the arguments are passed as JSON strings and only the
  // classification of the result is returned, also as a JSON string
  private static final Source JSON_ADAPTER =
      Source.newBuilder(
              "js",
              "(f) => (o, c, h) => JSON.stringify("
                  + "f(JSON.parse(o), JSON.parse(c), JSON.parse(h))?.classification ?? null)",
              "json-adapter.js")
          .buildLiteral();

  // thread-safe and shared by all the contexts of the JVM, so they reuse the code it has parsed for
  // a script with the same name and content. It lives as long as the JVM
  private static final Engine ENGINE =
      Engine.newBuilder("js")
          // on a standard JDK Graal runs JS in interpreted mode and warns about it
          .option("engine.WarnInterpreterOnly", "false")
          .build();

  // DnaClassification ignores the fields it doesn't know
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Serial private static final long serialVersionUID = 1L;

  private final String script;
  private final String name;

  // created the first time it classifies, they can't be serialized
  private transient Context context;
  private transient Value classify;

  private JsScriptDnaClassifier(String script, String name) {
    this.script = script;
    this.name = name;
  }

  /** The default script, {@link #DEFAULT_SCRIPT}. */
  public static JsScriptDnaClassifier create() {
    return fromClasspath(DEFAULT_SCRIPT);
  }

  public static JsScriptDnaClassifier fromClasspath(String resource) {
    return fromSource(readClasspath(resource), resource);
  }

  public static JsScriptDnaClassifier fromSource(String script, String name) {
    return new JsScriptDnaClassifier(script, name);
  }

  private static String readClasspath(String resource) {
    try (InputStream in =
        JsScriptDnaClassifier.class.getClassLoader().getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalArgumentException(
            "DNA classification script not found in the classpath: " + resource);
      }
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read the DNA classification script " + resource, e);
    }
  }

  /** @throws org.graalvm.polyglot.PolyglotException if the script fails */
  @Override
  public DnaClassification classify(
      DnaOccurrence occurrence, Map<String, Object> context, List<SequenceHits> vsearchHits) {
    return classifyValues(occurrence, context, vsearchHits);
  }

  /** Classifies with any arguments Jackson can serialize, for testing the script. */
  DnaClassification classifyValues(Object occurrence, Object context, Object vsearchHits) {
    try {
      String result =
          classifyFunction().execute(json(occurrence), json(context), json(vsearchHits)).asString();
      return MAPPER.readValue(result, DnaClassification.class);
    } catch (IOException e) {
      throw new UncheckedIOException("Invalid result of the DNA classification script", e);
    }
  }

  private Value classifyFunction() {
    if (classify == null) {
      Context newContext = Context.newBuilder("js").engine(ENGINE).build();
      try {
        newContext.eval(Source.newBuilder("js", script, name).buildLiteral());
        Value function = newContext.getBindings("js").getMember(FUNCTION);
        if (function == null || !function.canExecute()) {
          throw new IllegalStateException(
              "The DNA classification script " + name + " has no function " + FUNCTION);
        }
        classify = newContext.eval(JSON_ADAPTER).execute(function);
        context = newContext;
      } catch (RuntimeException e) {
        newContext.close();
        throw e;
      }
    }
    return classify;
  }

  private static String json(Object value) throws IOException {
    return MAPPER.writeValueAsString(value);
  }

  @Override
  public void close() {
    if (context != null) {
      context.close();
      context = null;
      classify = null;
    }
  }
}
