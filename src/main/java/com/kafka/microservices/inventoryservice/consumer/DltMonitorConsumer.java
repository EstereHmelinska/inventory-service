package com.kafka.microservices.inventoryservice.consumer;

import com.kafka.microservices.inventoryservice.dto.OrderCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class DltMonitorConsumer {

    private static final Logger log = LoggerFactory.getLogger(DltMonitorConsumer.class);

    @KafkaListener(topics = "order-created.DLT", groupId = "dlt-monitor")
    public void consumeDeadLetter(OrderCreatedEvent failedEvent) {
        log.error("""
                Failed order message received in DLT:
                OrderId: {}
                CustomerId: {}
                Product: {}
                Quantity: {}""",
                failedEvent.orderId(),
                failedEvent.customerId(),
                failedEvent.product(),
                failedEvent.quantity()
        );
    }
}
