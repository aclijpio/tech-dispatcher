package com.techdispatcher.telemetry.kafka;

import com.techdispatcher.common.events.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Декларативное создание топиков при старте: KafkaAdmin сравнит желаемое с фактическим
 * и дополнит недостающее. Объявление топика живёт в модуле его продюсера.
 */
@Configuration
public class KafkaTopicConfig {

    /**
     * 3 партиции: потолок параллелизма чтения fleet-service (до 3 инстансов) и запас на рост парка.
     * Хэш ключа — murmur2(device_id) % 3. Увеличить число партиций позже можно, но опасно:
     * формула пересчитается и события одного ключа разъедутся по партициям. Уменьшить — нельзя.
     */
    @Bean
    NewTopic telemetryRaw() {
        return TopicBuilder.name(Topics.TELEMETRY_RAW)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
