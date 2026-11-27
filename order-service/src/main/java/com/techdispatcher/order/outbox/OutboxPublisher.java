package com.techdispatcher.order.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.techdispatcher.order.domain.OutboxMessage;
import com.techdispatcher.order.repo.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Релей outbox: вычитывает неопубликованные строки и отправляет их в Kafka.
 *
 * Гарантия — at-least-once: если процесс упал между отправкой и пометкой published_at,
 * строка будет отправлена ещё раз. Консьюмер саги идемпотентен (dedupe по order_id).
 *
 * Для масштабирования на несколько инстансов строки нужно захватывать с блокировкой
 * (SELECT ... FOR UPDATE SKIP LOCKED), иначе два инстанса отправят одну строку дважды.
 * В пет-проекте — один инстанс, поэтому упрощено (и это зазубренная тема собеседований).
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public OutboxPublisher(OutboxRepository outboxRepository,
                           KafkaTemplate<String, Object> kafkaTemplate,
                           ObjectMapper objectMapper) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Scheduled(fixedDelay = 1000)
    public void publishPending() {
        for (OutboxMessage row : outboxRepository.findTop50ByPublishedAtIsNullOrderByCreatedAtAsc()) {
            try {
                // payload хранится строкой; парсим обратно в Map, чтобы JsonSerializer
                // выдал в Kafka ровно тот же JSON без двойного экранирования
                Object payload = objectMapper.readValue(row.getPayload(), Object.class);
                kafkaTemplate.send(row.getTopic(), row.getKey(), payload).whenComplete((result, ex) -> {
                    if (ex == null) {
                        markPublished(row.getId());
                    } else {
                        log.error("Ошибка отправки outbox-строки {}: {}", row.getId(), ex.getMessage());
                    }
                });
            } catch (Exception e) {
                log.error("Не удалось обработать outbox-строку {}", row.getId(), e);
            }
        }
    }

    private void markPublished(UUID id) {
        outboxRepository.findById(id).ifPresent(row -> {
            row.setPublishedAt(Instant.now());
            outboxRepository.save(row);
        });
    }
}
