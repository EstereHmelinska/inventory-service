package com.kafka.microservices.inventoryservice.service;

import com.kafka.microservices.inventoryservice.dto.InventoryResultEvent;
import com.kafka.microservices.inventoryservice.dto.OrderCreatedEvent;
import com.kafka.microservices.inventoryservice.entity.InventoryStatus;
import com.kafka.microservices.inventoryservice.entity.ProcessedMessage;
import com.kafka.microservices.inventoryservice.producer.InventoryEventProducer;
import com.kafka.microservices.inventoryservice.repository.ProcessedMessageRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.SendResult;

import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class InventoryServiceTest {

    @Mock
    private InventoryEventProducer inventoryEventProducer;

    @Mock
    private ProcessedMessageRepository processedMessageRepository;

    private InventoryService inventoryService;

    @BeforeEach
    void setUp() {
        inventoryService = new InventoryService(inventoryEventProducer,  processedMessageRepository, 5);
    }

    @Test
    void checkInventory_shouldReturnAvailableWhenQuantityIsWithinStock() {
        // Arrange
        UUID orderId = UUID.randomUUID();

        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                orderId,
                17L,
                "Phone",
                5,
                LocalDateTime.now()
        );

        when(processedMessageRepository.existsById(orderId))
                .thenReturn(false);

        when(inventoryEventProducer.publishInventoryResult(any(InventoryResultEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        ArgumentCaptor<InventoryResultEvent> eventCaptor =
                ArgumentCaptor.forClass(InventoryResultEvent.class);
        ArgumentCaptor<ProcessedMessage> messageCaptor =
                ArgumentCaptor.forClass(ProcessedMessage.class);

        // Act
        inventoryService.checkInventory(orderEvent);

        // Verify
        verify(inventoryEventProducer).publishInventoryResult(eventCaptor.capture());
        verify(processedMessageRepository).save(messageCaptor.capture());

        InventoryResultEvent resultEvent = eventCaptor.getValue();
        ProcessedMessage savedMessage = messageCaptor.getValue();

        // Assert
        assertEquals(orderId, resultEvent.orderId());
        assertEquals(InventoryStatus.AVAILABLE, resultEvent.status());
        assertEquals(orderId, savedMessage.getOrderId());
        assertNotNull(savedMessage.getProcessedAt());
    }

    @Test
    void checkInventory_shouldReturnOutOfStockWhenQuantityExceedsStock() {
        // Arrange
        UUID orderId = UUID.randomUUID();

        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                orderId,
                18L,
                "Headphones",
                6,
                LocalDateTime.now()
        );

        when(processedMessageRepository.existsById(orderId))
                .thenReturn(false);

        when(inventoryEventProducer.publishInventoryResult(any(InventoryResultEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        ArgumentCaptor<InventoryResultEvent> eventCaptor =
                ArgumentCaptor.forClass(InventoryResultEvent.class);

        // Act
        inventoryService.checkInventory(orderEvent);

        // Verify
        verify(inventoryEventProducer).publishInventoryResult(eventCaptor.capture());
        verify(processedMessageRepository).save(any(ProcessedMessage.class));

        InventoryResultEvent resultEvent = eventCaptor.getValue();

        // Assert
        assertEquals(orderId, resultEvent.orderId());
        assertEquals(InventoryStatus.OUT_OF_STOCK, resultEvent.status());
    }

    @Test
    void checkInventory_shouldRejectInvalidQuantity() {
        // Arrange
        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(),
                19L,
                "Laptop",
                0,
                LocalDateTime.now()
        );

        when(processedMessageRepository.existsById(orderEvent.orderId()))
                .thenReturn(false);

        // Act & Assert
        assertThrows(IllegalArgumentException.class,
                () -> inventoryService.checkInventory(orderEvent));

        // Verify
        verify(inventoryEventProducer, never()).publishInventoryResult(
                org.mockito.ArgumentMatchers.any(InventoryResultEvent.class));
        verify(processedMessageRepository, never()).save(any(ProcessedMessage.class));
    }

    @Test
    void checkInventory_shouldSkipDuplicateOrder(){
        // Arrange
        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(),
                1L,
                "Keyboard",
                2,
                LocalDateTime.now()
        );

        when(processedMessageRepository.existsById(orderEvent.orderId()))
                .thenReturn(true);

        // Act
        inventoryService.checkInventory(orderEvent);

        // Verify
        verify(inventoryEventProducer, never()).publishInventoryResult(any(InventoryResultEvent.class));
        verify(processedMessageRepository, never()).save(any(ProcessedMessage.class));
    }

    @Test
    void checkInventory_shouldNotSaveOrderWhenPublishingFails(){
        // Arrange
        OrderCreatedEvent orderEvent = new OrderCreatedEvent(
                UUID.randomUUID(),
                16L,
                "Mouse",
                1,
                LocalDateTime.now()
        );

        when(processedMessageRepository.existsById(orderEvent.orderId()))
                .thenReturn(false);

        CompletableFuture<SendResult<String, InventoryResultEvent>> failure =
                new CompletableFuture<>();

        failure.completeExceptionally(new RuntimeException("Kafka publishing failed"));

        when(inventoryEventProducer.publishInventoryResult(any(InventoryResultEvent.class)))
                .thenReturn(failure);
        // Act & Assert
        assertThrows(CompletionException.class, ()-> inventoryService.checkInventory(orderEvent));

        // Verify
        verify(inventoryEventProducer).publishInventoryResult(any(InventoryResultEvent.class));
        verify(processedMessageRepository, never()).save(any(ProcessedMessage.class));
    }
}
