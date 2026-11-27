package com.techdispatcher.notification.consumer;

import com.techdispatcher.common.events.FleetStatusEvent;
import com.techdispatcher.common.events.OrderEvent;
import com.techdispatcher.common.events.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Консьюмер нескольких топиков в одной группе notification-service.
 * Уведомления пишутся в лог — в реальном сервисе здесь были бы email/push/мессенджер.
 *
 * Демо DLQ: сообщение с vehicleId/orderId, начинающимся на "poison", вызывает исключение —
 * ретраи, затем <topic>.DLT. Как воспроизвести — см. README (раздел «Демо-сценарии»).
 */
@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    @KafkaListener(
            topics = Topics.FLEET_STATUS_CHANGED,
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.FleetStatusEvent"})
    public void onFleetStatus(FleetStatusEvent event) {
        requireNotPoison(event.vehicleId());
        log.info("Уведомление: машина {} теперь {} ({})",
                event.vehicleId(), event.available() ? "доступна" : "недоступна", event.reason());
    }

    @KafkaListener(
            topics = Topics.ORDER_CREATED,
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.OrderEvent"})
    public void onOrderCreated(OrderEvent event) {
        requireNotPoison(String.valueOf(event.orderId()));
        log.info("Уведомление: создана заявка {}", event.orderId());
    }

    @KafkaListener(
            topics = Topics.ORDER_DISPATCHED,
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.OrderEvent"})
    public void onOrderDispatched(OrderEvent event) {
        log.info("Уведомление: заявка {} назначена на машину {}", event.orderId(), event.vehicleId());
    }

    @KafkaListener(
            topics = Topics.ORDER_FAILED,
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.OrderEvent"})
    public void onOrderFailed(OrderEvent event) {
        log.info("Уведомление: заявка {} НЕ назначена: {}", event.orderId(), event.reason());
    }

    private static void requireNotPoison(String id) {
        if (id != null && id.startsWith("poison")) {
            throw new IllegalStateException("Симуляция сбоя обработки poison-сообщения (демо DLQ)");
        }
    }
}
