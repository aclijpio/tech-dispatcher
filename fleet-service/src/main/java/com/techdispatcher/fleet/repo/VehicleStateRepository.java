package com.techdispatcher.fleet.repo;

import com.techdispatcher.fleet.domain.VehicleState;
import org.springframework.data.jpa.repository.JpaRepository;

public interface VehicleStateRepository extends JpaRepository<VehicleState, String> {
}
