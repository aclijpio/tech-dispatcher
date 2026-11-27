package com.techdispatcher.common.events;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

import java.util.UUID;

/** Компенсация саги: резервирование отменено, машина возвращается в парк. */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record ReservationCancelledEvent(
        UUID orderId,
        String vehicleId,
        String reason,
        long occurredAt
) {
}
