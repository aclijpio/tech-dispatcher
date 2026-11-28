package com.techdispatcher.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.techdispatcher.order.api.OrderController;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Аутентификация на настоящем Keycloak (Testcontainers + realm-tech-dispatcher.json):
 *   - без токена            → 401 Unauthorized;
 *   - роль DISPATCHER       → 201 Created;
 *   - роль DEVICE (чужая)   → 403 Forbidden.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class OrderAuthIntegrationTest {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    /** Keycloak стартует вручную в @DynamicPropertySource: issuer зависит от случайного порта. */
    static final GenericContainer<?> keycloak = new GenericContainer<>(DockerImageName.parse("quay.io/keycloak/keycloak:26.0"))
            .withEnv("KEYCLOAK_ADMIN", "admin")
            .withEnv("KEYCLOAK_ADMIN_PASSWORD", "admin")
            .withCommand("start-dev", "--import-realm")
            .withExposedPorts(8080)
            .withCopyFileToContainer(
                    MountableFile.forClasspathResource("keycloak/realm-tech-dispatcher.json"),
                    "/opt/keycloak/data/import/realm-tech-dispatcher.json")
            .waitingFor(Wait.forHttp("/realms/tech-dispatcher").forStatusCode(200)
                    .withStartupTimeout(Duration.ofMinutes(3)));

    @DynamicPropertySource
    static void keycloakProps(DynamicPropertyRegistry registry) {
        keycloak.start();
        registry.add("spring.security.oauth2.resourceserver.jwt.issuer-uri", OrderAuthIntegrationTest::issuerUri);
    }

    static String authUrl() {
        return "http://" + keycloak.getHost() + ":" + keycloak.getMappedPort(8080);
    }

    static String issuerUri() {
        return authUrl() + "/realms/tech-dispatcher";
    }

    /** client credentials: клиент сам себе токен без участия человека. */
    static String token(String clientId, String clientSecret) throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        String form = "grant_type=client_credentials&client_id=" + clientId + "&client_secret=" + clientSecret;
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(issuerUri() + "/protocol/openid-connect/token"))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form))
                .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        return new ObjectMapper().readTree(response.body()).path("access_token").asText();
    }

    @Autowired
    TestRestTemplate rest;

    @Test
    void withoutTokenReturns401() {
        var response = rest.postForEntity("/api/orders",
                new OrderController.CreateOrderRequest("без токена"), String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    @Test
    void dispatcherTokenCreatesOrder() throws Exception {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(token("dispatcher-cli", "dispatcher-secret"));
        var response = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of("description", "заявка с токеном диспетчера"), headers), String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    @Test
    void deviceRoleIsForbiddenOnOrders() throws Exception {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(token("telemetry-emulator", "telemetry-secret"));
        var response = rest.exchange("/api/orders", HttpMethod.POST,
                new HttpEntity<>(Map.of("description", "устройство пытается создать заявку"), headers), String.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    }
}
