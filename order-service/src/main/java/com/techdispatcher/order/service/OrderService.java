package com.techdispatcher.order.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.techdispatcher.common.events.OrderEvent;
import com.techdispatcher.common.events.OrderType;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.order.domain.Order;
import com.techdispatcher.order.domain.OrderStatus;
import com.techdispatcher.order.domain.OutboxMessage;
import com.techdispatcher.order.repo.OrderRepository;
import com.techdispatcher.order.repo.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public OrderService(OrderRepository orderRepository,
                        OutboxRepository outboxRepository,
                        ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Outbox-паттерн: заявка и событие order.created сохраняются В ОДНОЙ транзакции.
     * Либо в БД попадут оба, либо ни один — «заявка без события» невозможна.
     * Kafka сюда не вызывается: отправка — задача отдельного релея (OutboxPublisher).
     */
    @Transactional
    public Order create(String description) {
        Order order = new Order(UUID.randomUUID(), description, OrderStatus.CREATED, Instant.now());
        orderRepository.save(order);

        OrderEvent event = new OrderEvent(
                OrderType.ORDER_CREATED, order.getId(), null, null, System.currentTimeMillis());
        outboxRepository.save(new OutboxMessage(
                Topics.ORDER_CREATED, order.getId().toString(), toJson(event)));
        log.info("Создана заявка {}", order.getId());
        return order;
    }

    @Transactional(readOnly = true)
    public List<Order> findAll() {
        return orderRepository.findAll();
    }

    @Transactional(readOnly = true)
    public Optional<Order> findById(UUID id) {
        return orderRepository.findById(id);
    }

    /** Сага подтвердила назначение. */
    @Transactional
    public void markDispatched(UUID orderId, String vehicleId) {
        orderRepository.findById(orderId).ifPresent(order -> {
            order.setStatus(OrderStatus.DISPATCHED);
            order.setVehicleId(vehicleId);
            order.setUpdatedAt(Instant.now());
            orderRepository.save(order);
            log.info("Заявка {} назначена на машину {}", orderId, vehicleId);
        });
    }

    /** Сага не смогла назначить машину. Поздний FAILED после DISPATCHED игнорируем. */
    @Transactional
    public void markFailed(UUID orderId, String reason) {
        orderRepository.findById(orderId).ifPresent(order -> {
            if (order.getStatus() != OrderStatus.CREATED) {
                return;
            }
            order.setStatus(OrderStatus.FAILED);
            order.setUpdatedAt(Instant.now());
            orderRepository.save(order);
            log.info("Заявка {} не назначена: {}", orderId, reason);
        });
    }

    private String toJson(OrderEvent event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Не удалось сериализовать событие заявки", e);
        }
    }
}
