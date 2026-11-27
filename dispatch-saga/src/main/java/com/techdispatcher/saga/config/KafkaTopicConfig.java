package com.techdispatcher.saga.config;

import com.techdispatcher.common.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    NewTopic dispatchReserved() {
        return TopicBuilder.name(Topics.DISPATCH_RESERVED).partitions(2).replicas(1).build();
    }

    @Bean
    NewTopic dispatchCancelled() {
        return TopicBuilder.name(Topics.DISPATCH_CANCELLED).partitions(2).replicas(1).build();
    }
}
