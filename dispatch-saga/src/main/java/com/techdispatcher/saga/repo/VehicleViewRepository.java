package com.techdispatcher.saga.repo;

import com.techdispatcher.saga.domain.VehicleView;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

public interface VehicleViewRepository extends JpaRepository<VehicleView, String> {

    List<VehicleView> findByAvailableTrueOrderByUpdatedAtAsc();

    /**
     * Атомарное резервирование: помечаем занятой ТОЛЬКО если она ещё свободна.
     * Возвращает 0 строк, если машину успел забрать другой инстанс саги.
     * Условие в WHERE — защита от гонки двойного резервирования.
     */
    @Transactional
    @Modifying
    @Query("update VehicleView v set v.available = false, v.updatedAt = :now "
            + "where v.vehicleId = :vehicleId and v.available = true")
    int reserveIfAvailable(@Param("vehicleId") String vehicleId, @Param("now") Instant now);

    /** Атомарное освобождение при компенсации. */
    @Transactional
    @Modifying
    @Query("update VehicleView v set v.available = true, v.updatedAt = :now "
            + "where v.vehicleId = :vehicleId and v.available = false")
    int releaseIfUnavailable(@Param("vehicleId") String vehicleId, @Param("now") Instant now);
}
