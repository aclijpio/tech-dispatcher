package com.techdispatcher.telemetry.api;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import com.techdispatcher.common.events.VehicleStatus;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/** Тело запроса от эмулятора/устройства. Валидация на границе: мусор не должен дойти до Kafka. */
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record TelemetryRequest(
        @NotBlank String deviceId,
        @NotNull VehicleStatus status,
        @NotNull Double latitude,
        @NotNull Double longitude,
        @NotNull @Min(0) @Max(100) Integer fuelLevel,
        @NotNull Double temperature,
        Long occurredAt
) {
}
