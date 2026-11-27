package com.techdispatcher.notification;

import com.techdispatcher.common.events.FleetStatusEvent;
import com.techdispatcher.common.events.Topics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.awaitility.Awaitility.await;

/**
 * Демо retry+DLQ: poison-сообщение валит обработчик,
 * DefaultErrorHandler делает 3 ретрая и Recoverer публикует в fleet.status-changed.DLT.
 */
@SpringBootTest
@Testcontainers
class NotificationDlqIntegrationTest {

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Test
    void poisonMessageEndsUpInDltAfterRetries() throws Exception {
        kafkaTemplate.send(Topics.FLEET_STATUS_CHANGED, "poison-1",
                new FleetStatusEvent("poison-1", true, "TELEMETRY", System.currentTimeMillis())).get();

        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-dlt-reader");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(Topics.FLEET_STATUS_CHANGED + Topics.DLT_SUFFIX));
            await().atMost(Duration.ofSeconds(30)).until(() ->
                    !consumer.poll(Duration.ofMillis(500)).isEmpty());
        }
    }
}
