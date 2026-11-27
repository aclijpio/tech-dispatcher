package com.techdispatcher.saga.consumer;

import com.techdispatcher.common.events.OrderEvent;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.saga.saga.SagaOrchestrator;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderCreatedConsumer {

    private final SagaOrchestrator orchestrator;

    public OrderCreatedConsumer(SagaOrchestrator orchestrator) {
        this.orchestrator = orchestrator;
    }

    @KafkaListener(
            topics = Topics.ORDER_CREATED,
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.OrderEvent"})
    public void onOrderCreated(OrderEvent event) {
        orchestrator.onOrderCreated(event);
    }
}
