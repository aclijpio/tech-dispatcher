package com.techdispatcher.saga.repo;

import com.techdispatcher.saga.domain.Saga;
import com.techdispatcher.saga.domain.SagaState;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface SagaRepository extends JpaRepository<Saga, UUID> {

    boolean existsByOrderId(UUID orderId);

    Optional<Saga> findByOrderId(UUID orderId);

    Optional<Saga> findFirstByStateAndVehicleIdOrderByCreatedAtDesc(SagaState state, String vehicleId);

    List<Saga> findByState(SagaState state);
}
