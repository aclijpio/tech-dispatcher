package com.techdispatcher.common.events;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

/**
 * Изменение доступности машины. Причины (reason):
 * TELEMETRY   — изменилось состояние из телеметрии;
 * RESERVATION — машину зарезервировала сага;
 * RELEASE     — резервирование отменено (компенсация).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record FleetStatusEvent(
        String vehicleId,
        boolean available,
        String reason,
        long occurredAt
) {
}
