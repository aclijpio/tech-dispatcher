package com.techdispatcher.saga.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * Локальная копия доступности парка — материализованный взгляд на fleet.status-changed.
 * Сага не ходит в fleet-service по HTTP: между сервисами только события.
 */
@Entity
@Table(name = "vehicle_view")
public class VehicleView {

    @Id
    private String vehicleId;

    private boolean available;

    @Column(nullable = false)
    private Instant updatedAt;

    protected VehicleView() {
        // для JPA
    }

    public VehicleView(String vehicleId, boolean available) {
        this.vehicleId = vehicleId;
        this.available = available;
        this.updatedAt = Instant.now();
    }

    public String getVehicleId() {
        return vehicleId;
    }

    public boolean isAvailable() {
        return available;
    }

    public void setAvailable(boolean available) {
        this.available = available;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }
}
