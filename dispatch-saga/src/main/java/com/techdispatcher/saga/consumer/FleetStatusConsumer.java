package com.techdispatcher.saga.consumer;

import com.techdispatcher.common.events.FleetStatusEvent;
import com.techdispatcher.common.events.Topics;
import com.techdispatcher.saga.saga.SagaOrchestrator;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FleetStatusConsumer {

    private final SagaOrchestrator orchestrator;

    public FleetStatusConsumer(SagaOrchestrator orchestrator) {
        this.orchestrator = orchestrator;
    }

    @KafkaListener(
            topics = Topics.FLEET_STATUS_CHANGED,
            properties = {"spring.json.value.default.type=com.techdispatcher.common.events.FleetStatusEvent"})
    public void onFleetStatus(FleetStatusEvent event) {
        orchestrator.onFleetStatus(event);
    }
}
