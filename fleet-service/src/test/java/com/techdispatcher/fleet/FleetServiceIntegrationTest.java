package com.techdispatcher.fleet;

import com.techdispatcher.common.events.FleetStatusEvent;
import com.techdispatcher.common.events.TelemetryEvent;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.common.events.VehicleStatus;
import com.techdispatcher.fleet.repo.VehicleStateRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.awaitility.Awaitility.await;

/**
 * Интеграционный тест на реальных Kafka и PostgreSQL (Testcontainers).
 * Проверяем главный контракт fleet-service: телеметрия → состояние в БД → событие статуса.
 */
@SpringBootTest
@Testcontainers
class FleetServiceIntegrationTest {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    VehicleStateRepository repository;

    @Autowired
    TestListeners testListeners;

    /** Тестовый подписчик fleet.status-changed — проверяем, что сервис публикует события. */
    @TestConfiguration
    static class TestListeners {
        final List<FleetStatusEvent> statusEvents = Collections.synchronizedList(new ArrayList<>());

        @KafkaListener(
                topics = Topics.FLEET_STATUS_CHANGED,
                groupId = "test-status-collector",
                properties = {"spring.json.value.default.type=com.techdispatcher.common.events.FleetStatusEvent"})
        void collect(FleetStatusEvent event) {
            statusEvents.add(event);
        }
    }

    @Test
    void telemetryUpdatesStateAndPublishesStatusChanges() {
        // 1) рабочая машина: состояние в БД + событие "доступна"
        kafkaTemplate.send(Topics.TELEMETRY_RAW, "v-test",
                new TelemetryEvent("v-test", VehicleStatus.OK, 55.75, 52.40, 80, 85.0, System.currentTimeMillis()));

        await().atMost(Duration.ofSeconds(20)).until(() ->
                repository.findById("v-test").map(state -> state.isAvailable()).orElse(false));
        await().atMost(Duration.ofSeconds(20)).until(() ->
                testListeners.statusEvents.stream().anyMatch(e -> "v-test".equals(e.vehicleId()) && e.available()));

        // 2) сломалась: доступность перевернулась, событие "недоступна"
        kafkaTemplate.send(Topics.TELEMETRY_RAW, "v-test",
                new TelemetryEvent("v-test", VehicleStatus.BROKEN, 55.75, 52.40, 80, 85.0, System.currentTimeMillis()));

        await().atMost(Duration.ofSeconds(20)).until(() ->
                repository.findById("v-test").map(state -> !state.isAvailable()).orElse(false));
        await().atMost(Duration.ofSeconds(20)).until(() ->
                testListeners.statusEvents.stream().anyMatch(e -> "v-test".equals(e.vehicleId()) && !e.available()));
    }
}
