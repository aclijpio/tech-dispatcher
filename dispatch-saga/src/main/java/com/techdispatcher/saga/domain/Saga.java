package com.techdispatcher.saga.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/**
 * Экземпляр саги = один жизненный цикл назначения заявки.
 * Состояние пишется в БД ПЕРЕД отправкой события (write-ahead):
 * если процесс упал после отправки, но до записи — рассинхрона не будет,
 * упавший шаг будет повторён по факту доставки событий.
 */
@Entity
@Table(name = "saga")
public class Saga {

    @Id
    private UUID id;

    @Column(nullable = false, unique = true)
    private UUID orderId;

    private String vehicleId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaState state;

    @Column(nullable = false)
    private Instant createdAt;

    @Column(nullable = false)
    private Instant updatedAt;

    protected Saga() {
        // для JPA
    }

    public Saga(UUID orderId, String vehicleId, SagaState state) {
        this.id = UUID.randomUUID();
        this.orderId = orderId;
        this.vehicleId = vehicleId;
        this.state = state;
        this.createdAt = Instant.now();
        this.updatedAt = this.createdAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public String getVehicleId() {
        return vehicleId;
    }

    public SagaState getState() {
        return state;
    }

    public void setState(SagaState state) {
        this.state = state;
        this.updatedAt = Instant.now();
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }
}
