package com.techdispatcher.telemetry.api;

import com.techdispatcher.common.events.Topics;
import com.techdispatcher.common.events.TelemetryEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

import jakarta.validation.Valid;

@RestController
@RequestMapping("/api/telemetry")
public class TelemetryController {

    private static final Logger log = LoggerFactory.getLogger(TelemetryController.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public TelemetryController(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public record IngestResult(int accepted, String topic) {
    }

    /**
     * Принимает батч показаний и публикует каждое в telemetry.raw.
     * Ключ сообщения — deviceId: партиционер считает murmur2(device_id) % 3,
     * поэтому все события одной машины идут в одну партицию и в порядке отправки.
     * Отправляем fire-and-forget: у продюсера acks=all + ретраи, ошибка доставки
     * уйдёт в лог через callback продюсера (на проде — в метрики).
     */
    @PostMapping
    public ResponseEntity<IngestResult> ingest(@RequestBody @Valid List<TelemetryRequest> batch) {
        if (batch.isEmpty()) {
            return ResponseEntity.badRequest().build();
        }
        for (TelemetryRequest request : batch) {
            TelemetryEvent event = new TelemetryEvent(
                    request.deviceId(),
                    request.status(),
                    request.latitude(),
                    request.longitude(),
                    request.fuelLevel(),
                    request.temperature(),
                    request.occurredAt() != null ? request.occurredAt() : System.currentTimeMillis());
            kafkaTemplate.send(Topics.TELEMETRY_RAW, request.deviceId(), event);
        }
        log.info("Принято {} показаний от {} машин", batch.size(), countDevices(batch));
        return ResponseEntity.accepted().body(new IngestResult(batch.size(), Topics.TELEMETRY_RAW));
    }

    private static long countDevices(List<TelemetryRequest> batch) {
        return batch.stream().map(TelemetryRequest::deviceId).distinct().count();
    }
}
