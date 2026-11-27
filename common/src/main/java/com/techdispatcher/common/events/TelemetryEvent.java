package com.techdispatcher.common.events;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

/**
 * Показания телеметрии. Ключ сообщения в Kafka — deviceId,
 * поэтому все события одной машины летят в одну партицию по порядку отправки.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record TelemetryEvent(
        String deviceId,
        VehicleStatus status,
        double latitude,
        double longitude,
        int fuelLevel,
        double temperature,
        long occurredAt
) {
}
