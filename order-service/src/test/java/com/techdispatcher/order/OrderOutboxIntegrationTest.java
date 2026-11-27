package com.techdispatcher.order;

import com.techdispatcher.common.events.OrderEvent;
import com.techdispatcher.common.events.OrderType;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.order.domain.Order;
import com.techdispatcher.order.repo.OutboxRepository;
import com.techdispatcher.order.service.OrderService;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.annotation.KafkaListener;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Проверка outbox-паттерна: создание заявки атомарно кладёт событие в outbox,
 * релей публикует его в order.created и помечает строку опубликованной.
 */
@SpringBootTest
@Testcontainers
class OrderOutboxIntegrationTest {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    OrderService orderService;

    @Autowired
    OutboxRepository outboxRepository;

    @Autowired
    TestListeners testListeners;

    @TestConfiguration
    static class TestListeners {
        final List<OrderEvent> created = Collections.synchronizedList(new ArrayList<>());

        @KafkaListener(
                topics = Topics.ORDER_CREATED,
                groupId = "test-order-collector",
                properties = {"spring.json.value.default.type=com.techdispatcher.common.events.OrderEvent"})
        void collect(OrderEvent event) {
            created.add(event);
        }
    }

    @Test
    void outboxPublishesOrderCreatedEvent() {
        Order order = orderService.create("Доставка запчастей на базу");

        // событие долетело до топика
        await().atMost(Duration.ofSeconds(20)).until(() -> !testListeners.created.isEmpty());
        OrderEvent event = testListeners.created.get(0);
        assertThat(event.type()).isEqualTo(OrderType.ORDER_CREATED);
        assertThat(event.orderId()).isEqualTo(order.getId());

        // релей закоммитил отправку: неопубликованных строк не осталось
        await().atMost(Duration.ofSeconds(20)).until(() ->
                outboxRepository.findTop50ByPublishedAtIsNullOrderByCreatedAtAsc().isEmpty());
    }
}
