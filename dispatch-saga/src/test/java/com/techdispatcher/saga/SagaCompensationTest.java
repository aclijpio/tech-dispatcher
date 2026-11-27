package com.techdispatcher.saga;

import com.techdispatcher.common.events.FleetStatusEvent;
import com.techdispatcher.common.events.OrderEvent;
import com.techdispatcher.common.events.OrderType;
import com.techdispatcher.common.events.ReservationCancelledEvent;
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
 * Компенсация саги: подтверждение резервирования приходит, но «хаос» валит обработку —
 * сага обязана отменить резерв (dispatch.cancelled) и провалить заявку (order.failed).
 */
@SpringBootTest(properties = "dispatch.chaos.probability=1.0")
@Testcontainers
class SagaCompensationTest {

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
        final List<ReservationCancelledEvent> cancelled = Collections.synchronizedList(new ArrayList<>());
        final List<OrderEvent> failed = Collections.synchronizedList(new ArrayList<>());

        @KafkaListener(
                topics = Topics.DISPATCH_CANCELLED,
                groupId = "test-cancelled-collector",
                properties = {"spring.json.value.default.type=com.techdispatcher.common.events.ReservationCancelledEvent"})
        void collectCancelled(ReservationCancelledEvent event) {
            cancelled.add(event);
        }

        @KafkaListener(
                topics = Topics.ORDER_FAILED,
                groupId = "test-failed-collector",
                properties = {"spring.json.value.default.type=com.techdispatcher.common.events.OrderEvent"})
        void collectFailed(OrderEvent event) {
            failed.add(event);
        }
    }

    @Test
    void failedReservationIsCompensated() throws Exception {
        kafkaTemplate.send(Topics.FLEET_STATUS_CHANGED, "v-200",
                new FleetStatusEvent("v-200", true, "TELEMETRY", System.currentTimeMillis())).get();
        await().atMost(Duration.ofSeconds(20)).until(() ->
                vehicleViewRepository.findById("v-200").isPresent());

        UUID orderId = UUID.randomUUID();
        kafkaTemplate.send(Topics.ORDER_CREATED, orderId.toString(),
                new OrderEvent(OrderType.ORDER_CREATED, orderId, null, null, System.currentTimeMillis())).get();

        await().atMost(Duration.ofSeconds(20)).until(() ->
                sagaRepository.findByOrderId(orderId).map(s -> s.getState() == SagaState.RESERVING).orElse(false));
        String vehicleId = sagaRepository.findByOrderId(orderId).orElseThrow().getVehicleId();

        // fleet подтверждает резервирование, но хаос (probability=1.0) валит обработку в саге
        kafkaTemplate.send(Topics.FLEET_STATUS_CHANGED, vehicleId,
                new FleetStatusEvent(vehicleId, false, "RESERVATION", System.currentTimeMillis())).get();

        await().atMost(Duration.ofSeconds(20)).until(() ->
                sagaRepository.findByOrderId(orderId).map(s -> s.getState() == SagaState.COMPENSATED).orElse(false));

        // компенсация: машина возвращена в парк и заявке сообщён провал
        await().atMost(Duration.ofSeconds(20)).until(() -> !testListeners.cancelled.isEmpty());
        await().atMost(Duration.ofSeconds(20)).until(() -> !testListeners.failed.isEmpty());
        assertThat(testListeners.cancelled.get(0).orderId()).isEqualTo(orderId);
        assertThat(testListeners.failed.get(0).type()).isEqualTo(OrderType.ORDER_FAILED);
        assertThat(testListeners.failed.get(0).reason()).isNotBlank();
    }
}
