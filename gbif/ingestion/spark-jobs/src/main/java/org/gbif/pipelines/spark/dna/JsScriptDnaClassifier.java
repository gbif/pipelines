package org.gbif.pipelines.spark.dna;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import lombok.Data;
import org.gbif.dna.lookup.SequenceHits;
import org.gbif.pipelines.core.pojo.DnaClassification;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;

/**
 * A {@link DnaClassifier} that runs a JavaScript script with GraalJS. The script defines a function
 * {@code classify(occurrence, context, vsearchHits)} that returns {@code {gbifID, classification}},
 * like the sequence classifier ws did.
 *
 * <p>The arguments and the result cross into the script as JSON, so it sees plain JavaScript
 * objects, as it would in Node with {@code @gbif/dna-lookup}. The script has no access to the host:
 * no Java classes, files or network.
 *
 * <p>Not thread-safe, like the Graal context it holds: create one per Spark partition and close it.
 */
public class JsScriptDnaClassifier implements DnaClassifier {

  /** The script in the classpath used by default. */
  public static final String DEFAULT_SCRIPT = "dna/classify.js";

  static final String FUNCTION = "classify";

  // wraps the script function so the arguments and the result are passed as JSON strings
  private static final String JSON_ADAPTER =
      "(f) => (o, c, h) => JSON.stringify(f(JSON.parse(o), JSON.parse(c), JSON.parse(h)) ?? null)";

  private static final ObjectMapper MAPPER =
      new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

  private final Context context;
  private final Value classify;

  private JsScriptDnaClassifier(Source source) {
    this.context =
        Context.newBuilder("js")
            // on a standard JDK Graal runs JS in interpreted mode and warns about it on each
            // context
            .option("engine.WarnInterpreterOnly", "false")
            .build();
    try {
      context.eval(source);
      Value function = context.getBindings("js").getMember(FUNCTION);
      if (function == null || !function.canExecute()) {
        throw new IllegalStateException(
            "The DNA classification script " + source.getName() + " has no function " + FUNCTION);
      }
      this.classify = context.eval("js", JSON_ADAPTER).execute(function);
    } catch (RuntimeException e) {
      context.close();
      throw e;
    }
  }

  /** The default script, {@link #DEFAULT_SCRIPT}. */
  public static JsScriptDnaClassifier create() {
    return fromClasspath(DEFAULT_SCRIPT);
  }

  public static JsScriptDnaClassifier fromClasspath(String resource) {
    try (InputStream in =
        JsScriptDnaClassifier.class.getClassLoader().getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalArgumentException(
            "DNA classification script not found in the classpath: " + resource);
      }
      return fromSource(new String(in.readAllBytes(), StandardCharsets.UTF_8), resource);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read the DNA classification script " + resource, e);
    }
  }

  public static JsScriptDnaClassifier fromSource(String script, String name) {
    return new JsScriptDnaClassifier(Source.newBuilder("js", script, name).buildLiteral());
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
          classify.execute(json(occurrence), json(context), json(vsearchHits)).asString();
      ScriptResult scriptResult = MAPPER.readValue(result, ScriptResult.class);
      return scriptResult == null ? null : scriptResult.getClassification();
    } catch (IOException e) {
      throw new UncheckedIOException("Invalid result of the DNA classification script", e);
    }
  }

  private static String json(Object value) throws IOException {
    return MAPPER.writeValueAsString(value);
  }

  @Override
  public void close() {
    context.close();
  }

  /** What the script returns; the gbifID is echoed but the caller already knows it. */
  @Data
  static class ScriptResult {
    private String gbifID;
    private DnaClassification classification;
  }
}
