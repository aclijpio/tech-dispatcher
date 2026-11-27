package com.techdispatcher.common.events;

/**
 * Имена топиков — часть публичного контракта между сервисами.
 * Каждое имя меняется только вместе с консьюмерами и продюсерами.
 */
public final class Topics {
    private Topics() {
    }

    /** Телеметрия от машин. Ключ — device_id: события одной машины в одной партиции, порядок сохранён. */
    public static final String TELEMETRY_RAW = "telemetry.raw";

    /** Машина стала доступна/недоступна. Ключ — vehicle_id. */
    public static final String FLEET_STATUS_CHANGED = "fleet.status-changed";

    /** События жизненного цикла заявки. Ключ — order_id. */
    public static final String ORDER_CREATED = "order.created";
    public static final String ORDER_DISPATCHED = "order.dispatched";
    public static final String ORDER_FAILED = "order.failed";

    /** Резервирование машины сагой. Ключ — vehicle_id. */
    public static final String DISPATCH_RESERVED = "dispatch.reserved";
    public static final String DISPATCH_CANCELLED = "dispatch.cancelled";

    /** Суффикс dead-letter-топиков notification-service. */
    public static final String DLT_SUFFIX = ".DLT";
}
