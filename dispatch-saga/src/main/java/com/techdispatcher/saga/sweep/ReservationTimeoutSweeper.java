package com.techdispatcher.saga.sweep;

import com.techdispatcher.saga.domain.Saga;
import com.techdispatcher.saga.domain.SagaState;
import com.techdispatcher.saga.repo.SagaRepository;
import com.techdispatcher.saga.saga.SagaOrchestrator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Свипер зависших саг: fleet не подтвердил резервирование за отведённое время.
 * Это второй путь компенсации — не только по явному сбою.
 * Пока сага в RESERVING, машина в fleet остаётся занятой; отменяем резерв.
 */
@Component
public class ReservationTimeoutSweeper {

    private static final Logger log = LoggerFactory.getLogger(ReservationTimeoutSweeper.class);

    private final SagaRepository sagaRepository;
    private final SagaOrchestrator orchestrator;

    @Value("${dispatch.reservation-timeout:30s}")
    private Duration timeout;

    public ReservationTimeoutSweeper(SagaRepository sagaRepository, SagaOrchestrator orchestrator) {
        this.sagaRepository = sagaRepository;
        this.orchestrator = orchestrator;
    }

    @Scheduled(fixedDelay = 10_000)
    public void sweep() {
        Instant deadline = Instant.now().minus(timeout);
        for (Saga saga : sagaRepository.findByState(SagaState.RESERVING)) {
            if (saga.getUpdatedAt().isBefore(deadline)) {
                log.warn("Сага {}: резервирование машины {} не подтверждено за {} — компенсация",
                        saga.getId(), saga.getVehicleId(), timeout);
                orchestrator.compensate(saga, "таймаут подтверждения резервирования");
            }
        }
    }
}
