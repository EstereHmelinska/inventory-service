package com.kafka.microservices.inventoryservice.service;

import com.kafka.microservices.inventoryservice.dto.InventoryResultEvent;
import com.kafka.microservices.inventoryservice.dto.OrderCreatedEvent;
import com.kafka.microservices.inventoryservice.entity.InventoryStatus;
import com.kafka.microservices.inventoryservice.entity.ProcessedMessage;
import com.kafka.microservices.inventoryservice.producer.InventoryEventProducer;
import com.kafka.microservices.inventoryservice.repository.ProcessedMessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
public class InventoryService {

    private final InventoryEventProducer inventoryEventProducer;
    private final ProcessedMessageRepository processedMessageRepository;
    private final int availableStock;
    private final Logger log = LoggerFactory.getLogger(InventoryService.class);

    public InventoryService(InventoryEventProducer inventoryEventProducer, ProcessedMessageRepository processedMessageRepository,
                            @Value("${inventory.stock.default-quantity:5}") int availableStock) {
        this.inventoryEventProducer = inventoryEventProducer;
        this.processedMessageRepository = processedMessageRepository;
        this.availableStock = availableStock;
    }

    public void checkInventory(OrderCreatedEvent orderEvent) {
        if(processedMessageRepository.existsById(orderEvent.orderId())){
            log.warn("Duplicate order received: {}. Skipping processing.", orderEvent.orderId());
            return;
        }

        if (orderEvent.quantity() <= 0) {
            throw new IllegalArgumentException(
                    "Order quantity must be greater than zero");
        }

        InventoryStatus status;

        if (orderEvent.quantity() <= availableStock) {
            status = InventoryStatus.AVAILABLE;
        } else {
            status = InventoryStatus.OUT_OF_STOCK;
        }

        InventoryResultEvent resultEvent = new InventoryResultEvent(
                orderEvent.orderId(),
                status
        );

        inventoryEventProducer.publishInventoryResult(resultEvent).join();

        processedMessageRepository.save(ProcessedMessage.builder()
                .orderId(orderEvent.orderId())
                .processedAt(LocalDateTime.now())
                .build());
        log.info("Order {} successfully recorded as processed", orderEvent.orderId());
    }
}