package com.techdispatcher.notification.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Единый обработчик ошибок для всех листенеров сервиса:
 *   1) до 3 повторных попыток с паузой 1 с;
 *   2) после исчерпания — отправка в <topic>.DLT (DeadLetterPublishingRecoverer).
 *
 * Recoverer публикует оригинальный payload и добавляет заголовки:
 *   kafka_dlt-exception-fqcn / -exception-message / -original-topic / -original-partition ...
 * Провалится и DLT-публикация — запись залогируется, консьюмер продолжит работу.
 *
 * Важно: этот бин подхватывается boot-фабрикой по умолчанию, отдельные фабрики не нужны.
 */
@Configuration
public class KafkaErrorConfig {

    @Bean
    DefaultErrorHandler kafkaDefaultErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        return new DefaultErrorHandler(
                new DeadLetterPublishingRecoverer(kafkaTemplate),
                new FixedBackOff(1000L, 3L));
    }
}
