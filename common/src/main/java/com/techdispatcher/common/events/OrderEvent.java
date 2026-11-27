package com.techdispatcher.common.events;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

import java.util.UUID;

/**
 * Событие заявки в топиках order.created / order.dispatched / order.failed.
 * vehicleId и reason nullable: у созданной заявки машины ещё нет.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record OrderEvent(
        OrderType type,
        UUID orderId,
        String vehicleId,
        String reason,
        long occurredAt
) {
}
