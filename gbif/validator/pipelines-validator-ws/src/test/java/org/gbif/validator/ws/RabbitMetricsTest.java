package org.gbif.validator.ws;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.amqp.RabbitMetricsAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.metrics.export.prometheus.PrometheusMetricsExportAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

class RabbitMetricsTest {

  @Test
  void startsRabbitConnectionFactoryWithPrometheusMetrics() {
    try (var context = new AnnotationConfigApplicationContext(MetricsConfiguration.class)) {
      context.getBean("rabbitConnectionFactory", CachingConnectionFactory.class);

      var registry = context.getBean(PrometheusMeterRegistry.class);
      String scrape = registry.scrape();
      assertTrue(scrape.contains("# TYPE rabbitmq_connections gauge"), scrape);
    }
  }

  @ImportAutoConfiguration({
    RabbitAutoConfiguration.class,
    MetricsAutoConfiguration.class,
    PrometheusMetricsExportAutoConfiguration.class,
    RabbitMetricsAutoConfiguration.class
  })
  static class MetricsConfiguration {}
}
