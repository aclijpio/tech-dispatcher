package com.techdispatcher.fleet.consumer;

import com.techdispatcher.common.events.Topics;
import com.techdispatcher.common.events.TelemetryEvent;
import com.techdispatcher.fleet.service.FleetStateService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class TelemetryConsumer {

    private static final Logger log = LoggerFactory.getLogger(TelemetryConsumer.class);

    private final FleetStateService service;

    public TelemetryConsumer(FleetStateService service) {
        this.service = service;
    }

    /**
     * Ручной коммит: оффсет сдвигается ТОЛЬКО после записи в БД.
     * Падение между обработкой и коммитом = повторная обработка при перезапуске (at-least-once).
     * Поэтому обработчик обязан быть идемпотентным: applyTelemetry просто перезаписывает состояние.
     * При исключении ack не вызывается — DefaultErrorHandler повторит запись с паузой,
     * после исчерпания попыток пропустит её и залогирует (оффсет этой записи останется некоммитнутым).
     */
    @KafkaListener(
            topics = Topics.TELEMETRY_RAW,
            containerFactory = "manualAckContainerFactory",
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.TelemetryEvent"})
    public void onTelemetry(TelemetryEvent event, Acknowledgment ack) {
        log.debug("Телеметрия {}: {} топливо={}%", event.deviceId(), event.status(), event.fuelLevel());
        service.applyTelemetry(event);
        ack.acknowledge();
    }
}
