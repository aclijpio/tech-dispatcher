package com.techdispatcher.order.config;

import com.techdispatcher.common.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    NewTopic orderCreated() {
        return TopicBuilder.name(Topics.ORDER_CREATED).partitions(2).replicas(1).build();
    }

    @Bean
    NewTopic orderDispatched() {
        return TopicBuilder.name(Topics.ORDER_DISPATCHED).partitions(2).replicas(1).build();
    }

    @Bean
    NewTopic orderFailed() {
        return TopicBuilder.name(Topics.ORDER_FAILED).partitions(2).replicas(1).build();
    }
}
