package com.techdispatcher.notification.config;

import com.techdispatcher.common.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Объявляем DLQ-топики явно: не полагаемся на auto.create.topics
 * (в проде автосоздание обычно выключают).
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    NewTopic fleetStatusChangedDlt() {
        return TopicBuilder.name(Topics.FLEET_STATUS_CHANGED + Topics.DLT_SUFFIX).partitions(1).replicas(1).build();
    }

    @Bean
    NewTopic orderCreatedDlt() {
        return TopicBuilder.name(Topics.ORDER_CREATED + Topics.DLT_SUFFIX).partitions(1).replicas(1).build();
    }

    @Bean
    NewTopic orderDispatchedDlt() {
        return TopicBuilder.name(Topics.ORDER_DISPATCHED + Topics.DLT_SUFFIX).partitions(1).replicas(1).build();
    }

    @Bean
    NewTopic orderFailedDlt() {
        return TopicBuilder.name(Topics.ORDER_FAILED + Topics.DLT_SUFFIX).partitions(1).replicas(1).build();
    }
}
