package com.techdispatcher.saga;

import com.techdispatcher.common.events.FleetStatusEvent;
import com.techdispatcher.common.events.OrderEvent;
import com.techdispatcher.common.events.OrderType;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.saga.domain.SagaState;
import com.techdispatcher.saga.repo.SagaRepository;
import com.techdispatcher.saga.repo.VehicleViewRepository;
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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Счастливый путь саги: заявка → резервирование → подтверждение fleet → order.dispatched.
 * fleet-service в тесте не поднимается — его роль играет тест, публикующий события в
 * fleet.status-changed. Так проверяется протокол саги по отдельности.
 */
@SpringBootTest(properties = "dispatch.chaos.probability=0.0")
@Testcontainers
class SagaHappyPathTest {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    SagaRepository sagaRepository;

    @Autowired
    VehicleViewRepository vehicleViewRepository;

    @Autowired
    TestListeners testListeners;

    @TestConfiguration
    static class TestListeners {
        final List<OrderEvent> dispatched = Collections.synchronizedList(new ArrayList<>());

        @KafkaListener(
                topics = Topics.ORDER_DISPATCHED,
                groupId = "test-dispatched-collector",
                properties = {"spring.json.value.default.type=com.techdispatcher.common.events.OrderEvent"})
        void collect(OrderEvent event) {
            dispatched.add(event);
        }
    }

    @Test
    void orderAssignedToFreeVehicle() throws Exception {
        // 1) fleet: машина доступна (событие, которое в проде публикует fleet-service)
        kafkaTemplate.send(Topics.FLEET_STATUS_CHANGED, "v-100",
                new FleetStatusEvent("v-100", true, "TELEMETRY", System.currentTimeMillis())).get();
        await().atMost(Duration.ofSeconds(20)).until(() ->
                vehicleViewRepository.findById("v-100").isPresent());

        // 2) заявка создана
        UUID orderId = UUID.randomUUID();
        kafkaTemplate.send(Topics.ORDER_CREATED, orderId.toString(),
                new OrderEvent(OrderType.ORDER_CREATED, orderId, null, null, System.currentTimeMillis())).get();

        // 3) сага зарезервировала машину
        await().atMost(Duration.ofSeconds(20)).until(() ->
                sagaRepository.findByOrderId(orderId).map(s -> s.getState() == SagaState.RESERVING).orElse(false));
        String vehicleId = sagaRepository.findByOrderId(orderId).orElseThrow().getVehicleId();

        // 4) fleet подтверждает резервирование
        kafkaTemplate.send(Topics.FLEET_STATUS_CHANGED, vehicleId,
                new FleetStatusEvent(vehicleId, false, "RESERVATION", System.currentTimeMillis())).get();

        // 5) сага завершена, order.dispatched опубликован
        await().atMost(Duration.ofSeconds(20)).until(() ->
                sagaRepository.findByOrderId(orderId).map(s -> s.getState() == SagaState.COMPLETED).orElse(false));
        await().atMost(Duration.ofSeconds(20)).until(() -> !testListeners.dispatched.isEmpty());

        OrderEvent dispatched = testListeners.dispatched.get(0);
        assertThat(dispatched.type()).isEqualTo(OrderType.ORDER_DISPATCHED);
        assertThat(dispatched.orderId()).isEqualTo(orderId);
        assertThat(dispatched.vehicleId()).isEqualTo(vehicleId);
    }
}
