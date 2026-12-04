package com.kafka.microservices.inventoryservice.consumer;

import com.kafka.microservices.inventoryservice.dto.OrderCreatedEvent;
import com.kafka.microservices.inventoryservice.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Random;

@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);
    private final InventoryService inventoryService;
    private final Random random;

    @Autowired
    public OrderEventConsumer(InventoryService inventoryService){
        this(inventoryService, new Random());
    }

    public OrderEventConsumer(InventoryService inventoryService, Random random) {
        this.inventoryService = inventoryService;
        this.random = random;
    }

    @KafkaListener(topics = "order-created", groupId = "inventory-service-group")
    public void consumeOrderCreatedEvent(OrderCreatedEvent orderCreatedEvent){
        if(random.nextBoolean()){
            log.warn("Simulated temporary failure while processing order {}", orderCreatedEvent.orderId());
            throw new RuntimeException("Simulated random processing failure");
        }
        log.info("""
                 Processing order: 
                 OrderId: {}
                 Product: {}
                 Quantity: {}""",
                orderCreatedEvent.orderId(),
                orderCreatedEvent.product(),
                orderCreatedEvent.quantity());
        inventoryService.checkInventory(orderCreatedEvent);
    }

}
