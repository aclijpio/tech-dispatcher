package com.techdispatcher.fleet.service;

import com.techdispatcher.common.events.FleetStatusEvent;
import com.techdispatcher.common.events.ReservationCancelledEvent;
import com.techdispatcher.common.events.ReservationEvent;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.common.events.TelemetryEvent;
import com.techdispatcher.common.events.VehicleStatus;
import com.techdispatcher.fleet.domain.VehicleState;
import com.techdispatcher.fleet.repo.VehicleStateRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;

/**
 * Материализует поток событий в актуальное состояние машин.
 *
 * Идемпотентность: повторная обработка того же события телеметрии перезаписывает
 * состояние тем же значением — at-least-once безопасен.
 * Событие fleet.status-changed публикуем только при смене доступности:
 * консьюмеры ниже по потоку не должны получать шум.
 */
@Service
public class FleetStateService {

    private static final Logger log = LoggerFactory.getLogger(FleetStateService.class);

    /** Ниже этого остатка топлива машина считается недоступной. */
    static final int MIN_FUEL = 10;
    /** Перегрев. */
    static final double MAX_TEMP = 110.0;

    private final VehicleStateRepository repository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public FleetStateService(VehicleStateRepository repository, KafkaTemplate<String, Object> kafkaTemplate) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
    }

    public void applyTelemetry(TelemetryEvent event) {
        VehicleState state = repository.findById(event.deviceId())
                .orElseGet(() -> new VehicleState(event.deviceId()));
        boolean wasAvailable = state.isAvailable();

        state.setStatus(event.status());
        state.setLatitude(event.latitude());
        state.setLongitude(event.longitude());
        state.setFuelLevel(event.fuelLevel());
        state.setTemperature(event.temperature());
        state.setUpdatedAt(Instant.now());
        boolean available = event.status() == VehicleStatus.OK
                && event.fuelLevel() > MIN_FUEL
                && event.temperature() < MAX_TEMP;
        state.setAvailable(available);
        repository.save(state);

        if (available != wasAvailable) {
            publish(new FleetStatusEvent(event.deviceId(), available, "TELEMETRY", System.currentTimeMillis()));
        }
    }

    /** Сага зарезервировала машину: помечаем занятой и сообщаем всем. */
    public void applyReservation(ReservationEvent event) {
        repository.findById(event.vehicleId()).ifPresent(state -> {
            if (!state.isAvailable()) {
                log.warn("Резервирование машины {}, но она уже занята", event.vehicleId());
                return;
            }
            state.setAvailable(false);
            state.setUpdatedAt(Instant.now());
            repository.save(state);
            publish(new FleetStatusEvent(event.vehicleId(), false, "RESERVATION", System.currentTimeMillis()));
        });
    }

    /** Компенсация: резервирование отменено — возвращаем машину в парк. */
    public void applyRelease(ReservationCancelledEvent event) {
        // Упрощение: если машина сломалась во время резервирования, релиз всё равно пометит её доступной.
        // Следующая телеметрия исправит состояние (BROKEN -> available=false).
        repository.findById(event.vehicleId()).ifPresent(state -> {
            if (state.isAvailable()) {
                return;
            }
            state.setAvailable(true);
            state.setUpdatedAt(Instant.now());
            repository.save(state);
            publish(new FleetStatusEvent(event.vehicleId(), true, "RELEASE", System.currentTimeMillis()));
        });
    }

    private void publish(FleetStatusEvent event) {
        kafkaTemplate.send(Topics.FLEET_STATUS_CHANGED, event.vehicleId(), event);
        log.info("Машина {}: available={} ({})", event.vehicleId(), event.available(), event.reason());
    }
}
