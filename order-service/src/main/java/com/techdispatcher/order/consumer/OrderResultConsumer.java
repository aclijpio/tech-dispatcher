package com.techdispatcher.order.consumer;

import com.techdispatcher.common.events.OrderEvent;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.order.service.OrderService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Сага возвращает результат своей работы — обновляем статус заявки в БД,
 * чтобы REST-клиенты видели DISPATCHED/FAILED.
 */
@Component
public class OrderResultConsumer {

    private final OrderService orderService;

    public OrderResultConsumer(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(
            topics = {Topics.ORDER_DISPATCHED, Topics.ORDER_FAILED},
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.OrderEvent"})
    public void onResult(OrderEvent event) {
        switch (event.type()) {
            case ORDER_DISPATCHED -> orderService.markDispatched(event.orderId(), event.vehicleId());
            case ORDER_FAILED -> orderService.markFailed(event.orderId(), event.reason());
            default -> {
                // ORDER_CREATED сюда не приходит
            }
        }
    }
}
