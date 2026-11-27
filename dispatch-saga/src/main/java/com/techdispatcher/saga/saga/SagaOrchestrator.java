package com.techdispatcher.saga.saga;

import com.techdispatcher.common.events.FleetStatusEvent;
import com.techdispatcher.common.events.OrderEvent;
import com.techdispatcher.common.events.OrderType;
import com.techdispatcher.common.events.ReservationCancelledEvent;
import com.techdispatcher.common.events.ReservationEvent;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.saga.domain.Saga;
import com.techdispatcher.saga.domain.SagaState;
import com.techdispatcher.saga.domain.VehicleView;
import com.techdispatcher.saga.repo.SagaRepository;
import com.techdispatcher.saga.repo.VehicleViewRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.concurrent.ExecutionException;

/**
 * Оркестратор саги назначения машины.
 *
 * Протокол:
 *   order.created ──> [выбор машины] ──> dispatch.reserved
 *   fleet подтверждает (fleet.status-changed available=false reason=RESERVATION)
 *     ├─ ok     ──> order.dispatched (COMPLETED)
 *     └─ сбой   ──> dispatch.cancelled + order.failed (COMPENSATED)
 *
 * Идемпотентность: order.created дедуплицируется по orderId (existsByOrderId).
 * Порядок и дедупликация работают, потому что order.created ключуется order_id —
 * все события одной заявки в одной партиции и читаются по порядку.
 */
@Service
public class SagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(SagaOrchestrator.class);

    private final SagaRepository sagaRepository;
    private final VehicleViewRepository vehicleViewRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final java.util.Random random = new java.util.Random();

    /** Вероятность «хаоса» для демонстрации компенсации: DISPATCH_CHAOS_PROBABILITY. */
    @Value("${dispatch.chaos.probability:0.25}")
    private double chaosProbability;

    public SagaOrchestrator(SagaRepository sagaRepository,
                            VehicleViewRepository vehicleViewRepository,
                            KafkaTemplate<String, Object> kafkaTemplate) {
        this.sagaRepository = sagaRepository;
        this.vehicleViewRepository = vehicleViewRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    public void onOrderCreated(OrderEvent event) {
        if (event.type() != OrderType.ORDER_CREATED) {
            return;
        }
        if (sagaRepository.existsByOrderId(event.orderId())) {
            log.info("Заявка {} уже обрабатывается/обработана — дубликат игнорируем", event.orderId());
            return;
        }

        var free = vehicleViewRepository.findByAvailableTrueOrderByUpdatedAtAsc().stream().findFirst();
        if (free.isEmpty()) {
            log.warn("Заявка {}: свободных машин нет", event.orderId());
            sagaRepository.save(new Saga(event.orderId(), null, SagaState.FAILED_NO_VEHICLE));
            send(Topics.ORDER_FAILED, event.orderId().toString(),
                    new OrderEvent(OrderType.ORDER_FAILED, event.orderId(), null, "нет свободных машин",
                            System.currentTimeMillis()));
            return;
        }

        String vehicleId = free.get().getVehicleId();
        // Атомарный захват: если между выбором и обновлением машину заняли, update вернёт 0 строк.
        if (vehicleViewRepository.reserveIfAvailable(vehicleId, Instant.now()) == 0) {
            log.warn("Заявка {}: машина {} успела уйти другому заказу", event.orderId(), vehicleId);
            sagaRepository.save(new Saga(event.orderId(), null, SagaState.FAILED_NO_VEHICLE));
            send(Topics.ORDER_FAILED, event.orderId().toString(),
                    new OrderEvent(OrderType.ORDER_FAILED, event.orderId(), null, "машина занята другим заказом",
                            System.currentTimeMillis()));
            return;
        }

        // Сначала фиксируем состояние в БД, потом отправляем команду (write-ahead).
        Saga saga = sagaRepository.save(new Saga(event.orderId(), vehicleId, SagaState.RESERVING));
        send(Topics.DISPATCH_RESERVED, vehicleId,
                new ReservationEvent(saga.getId(), event.orderId(), vehicleId, System.currentTimeMillis()));
        log.info("Заявка {}: резервирование машины {} (сага {})", event.orderId(), vehicleId, saga.getId());
    }

    public void onFleetStatus(FleetStatusEvent event) {
        // 1) обновляем локальную копию парка (upsert: событие может прийти раньше любых других)
        VehicleView view = vehicleViewRepository.findById(event.vehicleId())
                .orElseGet(() -> new VehicleView(event.vehicleId(), event.available()));
        view.setAvailable(event.available());
        view.setUpdatedAt(Instant.now());
        vehicleViewRepository.save(view);

        // 2) подтверждение нашего резервирования
        if (!event.available() && "RESERVATION".equals(event.reason())) {
            sagaRepository
                    .findFirstByStateAndVehicleIdOrderByCreatedAtDesc(SagaState.RESERVING, event.vehicleId())
                    .ifPresent(saga -> {
                        if (chaosShouldFail()) {
                            compensate(saga, "chaos: сбой подтверждения резервирования");
                        } else {
                            saga.setState(SagaState.COMPLETED);
                            sagaRepository.save(saga);
                            send(Topics.ORDER_DISPATCHED, saga.getOrderId().toString(),
                                    new OrderEvent(OrderType.ORDER_DISPATCHED, saga.getOrderId(),
                                            saga.getVehicleId(), null, System.currentTimeMillis()));
                            log.info("Сага {} завершена: заявка {} назначена на машину {}",
                                    saga.getId(), saga.getOrderId(), saga.getVehicleId());
                        }
                    });
        }
    }

    /**
     * Компенсация: откатываем то, что уже сделали, в обратном порядке.
     * Порядок важен: сначала возвращаем машину, потом сообщаем заявке о провале.
     */
    public void compensate(Saga saga, String reason) {
        saga.setState(SagaState.COMPENSATED);
        sagaRepository.save(saga);
        if (saga.getVehicleId() != null) {
            send(Topics.DISPATCH_CANCELLED, saga.getVehicleId(),
                    new ReservationCancelledEvent(saga.getOrderId(), saga.getVehicleId(), reason,
                            System.currentTimeMillis()));
        }
        send(Topics.ORDER_FAILED, saga.getOrderId().toString(),
                new OrderEvent(OrderType.ORDER_FAILED, saga.getOrderId(), saga.getVehicleId(), reason,
                        System.currentTimeMillis()));
        log.warn("Сага {} скомпенсирована: {}", saga.getId(), reason);
    }

    private boolean chaosShouldFail() {
        return chaosProbability > 0 && random.nextDouble() < chaosProbability;
    }

    /** Блокирующая отправка: к следующей записи переходим только после подтверждения брокера. */
    private void send(String topic, String key, Object event) {
        try {
            kafkaTemplate.send(topic, key, event).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Отправка в " + topic + " прервана", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Не удалось отправить событие в " + topic, e);
        }
    }
}
