package com.techdispatcher.saga.domain;

/** Машина состояний саги назначения. */
public enum SagaState {
    /** Машина выбрана, команда dispatch.reserved отправлена, ждём подтверждения fleet. */
    RESERVING,
    /** Машина закреплена за заявкой, order.dispatched отправлен. */
    COMPLETED,
    /** Свободной машины не нашлось — компенсировать нечего, заявке отправлен order.failed. */
    FAILED_NO_VEHICLE,
    /** Резервирование не удалось/отменено: dispatch.cancelled + order.failed отправлены. */
    COMPENSATED
}
