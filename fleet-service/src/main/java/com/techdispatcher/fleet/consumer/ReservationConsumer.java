package com.techdispatcher.fleet.consumer;

import com.techdispatcher.common.events.ReservationCancelledEvent;
import com.techdispatcher.common.events.ReservationEvent;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.fleet.service.FleetStateService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Команды саги: резервирование и его отмена.
 * Тут авто-коммит (boot-фабрика по умолчанию): ошибки маловероятны,
 * а обработка идемпотентна, повтор безопасен.
 */
@Component
public class ReservationConsumer {

    private final FleetStateService service;

    public ReservationConsumer(FleetStateService service) {
        this.service = service;
    }

    @KafkaListener(
            topics = Topics.DISPATCH_RESERVED,
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.ReservationEvent"})
    public void onReserved(ReservationEvent event) {
        service.applyReservation(event);
    }

    @KafkaListener(
            topics = Topics.DISPATCH_CANCELLED,
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.ReservationCancelledEvent"})
    public void onCancelled(ReservationCancelledEvent event) {
        service.applyRelease(event);
    }
}
