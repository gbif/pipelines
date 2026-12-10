package org.gbif.pipelines.core.factory;

import com.fasterxml.jackson.core.JsonParseException;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.Retry;
import jakarta.annotation.Nullable;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.gbif.pipelines.core.config.model.RetryConfig;

/**
 * Creates the configuration to use a retry service.
 *
 * <p>By default it reads the configuration from the "properties" file.
 */
@NoArgsConstructor(access = AccessLevel.PRIVATE)
public class RetryFactory {

  /**
   * @return a new {@link Retry} instance using the supplied configuration.
   */
  public static Retry create(@Nullable RetryConfig retryConfig, String name) {
    return Retry.of(
        name,
        builder(retryConfig)
            .retryExceptions(JsonParseException.class, IOException.class, TimeoutException.class)
            .build());
  }

  /**
   * @param retryOn the exceptions to retry, e.g. connection errors and 5xx responses
   * @return a new {@link Retry} instance using the supplied configuration.
   */
  public static Retry create(
      @Nullable RetryConfig retryConfig, String name, Predicate<Throwable> retryOn) {
    return Retry.of(name, builder(retryConfig).retryOnException(retryOn).build());
  }

  private static io.github.resilience4j.retry.RetryConfig.Builder<Object> builder(
      @Nullable RetryConfig retryConfig) {
    RetryConfig config = Objects.isNull(retryConfig) ? new RetryConfig() : retryConfig;
    IntervalFunction intervalFn =
        IntervalFunction.ofExponentialRandomBackoff(
            config.getInitialIntervalMillis(),
            config.getMultiplier(),
            config.getRandomizationFactor());
    return io.github.resilience4j.retry.RetryConfig.custom()
        .maxAttempts(config.getMaxAttempts())
        .intervalFunction(intervalFn);
  }
}
