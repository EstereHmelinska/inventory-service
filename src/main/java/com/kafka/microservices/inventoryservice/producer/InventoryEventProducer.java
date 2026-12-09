package com.kafka.microservices.inventoryservice.producer;

import com.kafka.microservices.inventoryservice.dto.InventoryResultEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
public class InventoryEventProducer {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventProducer.class);
    private static final String TOPIC = "inventory-result";
    private final KafkaTemplate<String, InventoryResultEvent> kafkaTemplate;

    public InventoryEventProducer(KafkaTemplate<String, InventoryResultEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, InventoryResultEvent>> publishInventoryResult(InventoryResultEvent event) {
        CompletableFuture<SendResult<String, InventoryResultEvent>> future =
        kafkaTemplate.send(
                TOPIC,
                event.orderId().toString(),
                event);
        future.whenComplete((result, exception) -> {
                    if (exception != null) {
                        log.error("Failed to publish inventory result for order {}", event.orderId(), exception);
                    } else {
                        log.info("Published inventory result for order {}", event.orderId());
                    }
        });
        return future;
    }
}