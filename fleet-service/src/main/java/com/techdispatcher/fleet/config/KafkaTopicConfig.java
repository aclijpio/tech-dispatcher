package com.techdispatcher.fleet.config;

import com.techdispatcher.common.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    /** fleet.status-changed: ключ vehicle_id, 2 партиции. */
    @Bean
    NewTopic fleetStatusChanged() {
        return TopicBuilder.name(Topics.FLEET_STATUS_CHANGED)
                .partitions(2)
                .replicas(1)
                .build();
    }
}
