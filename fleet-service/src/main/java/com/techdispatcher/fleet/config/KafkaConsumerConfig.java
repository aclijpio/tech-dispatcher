package com.techdispatcher.fleet.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Фабрика контейнеров с ручным коммитом для telemetry.raw.
 * Остальные листенеры сервиса используют boot-фабрику по умолчанию (авто-коммит батчем).
 */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> manualAckContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, Object>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        // трейсинг: наблюдаемость для распределённого трейса (traceId из заголовков записей).
        // ВАЖНО: boot-свойство spring.kafka.listener.observation-enabled применяется только
        // к его автоконфигурированной фабрике — кастомную фабрику включаем вручную.
        factory.getContainerProperties().setObservationEnabled(true);
        // 3 попытки с паузой 1с между ними; после исчерпания обработчик ошибок
        // залогирует и пропустит запись (консьюмер не встанет на месте)
        factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(1000L, 2L)));
        return factory;
    }
}
