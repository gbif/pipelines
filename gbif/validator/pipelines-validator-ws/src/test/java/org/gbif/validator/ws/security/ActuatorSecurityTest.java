package org.gbif.validator.ws.security;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.gbif.ws.remoteauth.RemoteAuthClient;
import org.gbif.ws.server.filter.HttpServletRequestWrapperFilter;
import org.gbif.ws.server.filter.RequestHeaderParamUpdateFilter;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.info.InfoEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.servlet.ServletManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.security.servlet.SecurityAutoConfiguration;
import org.springframework.boot.autoconfigure.security.servlet.SecurityFilterAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.DispatcherServletAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.ServletWebServerFactoryAutoConfiguration;
import org.springframework.boot.autoconfigure.web.servlet.WebMvcAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

class ActuatorSecurityTest {

  @Test
  void permitsAnonymousActuatorRequestsOnManagementPort() throws Exception {
    try (var context =
        new SpringApplicationBuilder(TestConfiguration.class)
            .run(
                "--server.port=0",
                "--management.server.port=0",
                "--management.endpoints.web.exposure.include=info")) {
      var environment = context.getEnvironment();
      int appPort = environment.getRequiredProperty("local.server.port", Integer.class);
      int managementPort = environment.getRequiredProperty("local.management.port", Integer.class);
      assertNotEquals(appPort, managementPort);

      var client = HttpClient.newHttpClient();
      assertEquals(200, get(client, managementPort, "/actuator"));
      assertEquals(200, get(client, managementPort, "/actuator/info"));
      assertEquals(401, get(client, appPort, "/actuator/info"));
      assertEquals(401, get(client, appPort, "/validation"));
    }
  }

  private static int get(HttpClient client, int port, String path) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
            .timeout(Duration.ofSeconds(5))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
  }

  @Import(ValidatorWebSecurityConfigurer.class)
  @ImportAutoConfiguration({
    DispatcherServletAutoConfiguration.class,
    EndpointAutoConfiguration.class,
    InfoEndpointAutoConfiguration.class,
    ManagementContextAutoConfiguration.class,
    SecurityAutoConfiguration.class,
    SecurityFilterAutoConfiguration.class,
    ServletManagementContextAutoConfiguration.class,
    ServletWebServerFactoryAutoConfiguration.class,
    WebEndpointAutoConfiguration.class,
    WebMvcAutoConfiguration.class
  })
  static class TestConfiguration {

    @Bean
    RemoteAuthClient remoteAuthClient() {
      return (path, headers) -> {
        throw new AssertionError("Unexpected remote authentication request");
      };
    }

    @Bean
    HttpServletRequestWrapperFilter httpServletRequestWrapperFilter() {
      return new HttpServletRequestWrapperFilter(false);
    }

    @Bean
    RequestHeaderParamUpdateFilter requestHeaderParamUpdateFilter() {
      return new RequestHeaderParamUpdateFilter();
    }
  }
}
