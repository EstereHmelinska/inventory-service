package com.kafka.microservices.inventoryservice.consumer;

import com.kafka.microservices.inventoryservice.dto.OrderCreatedEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.time.LocalDateTime;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

@ExtendWith(OutputCaptureExtension.class)
class DltMonitorConsumerTest {

    @Test
    void consumeDeadLetter_shouldLogFailedOrderDetails(CapturedOutput output) {
        //Arrange
        UUID orderId = UUID.randomUUID();

        OrderCreatedEvent failedEvent = new OrderCreatedEvent(
                orderId,
                15L,
                "Laptop",
                3,
                LocalDateTime.now()
        );

        DltMonitorConsumer dltMonitorConsumer = new DltMonitorConsumer();

        //Act
        dltMonitorConsumer.consumeDeadLetter(failedEvent);

        //Assert
        String logs = output.getAll();
        assertTrue(logs.contains("Failed order message received in DLT:"));
        assertTrue(logs.contains(orderId.toString()));
        assertTrue(logs.contains("CustomerId: 15"));
        assertTrue(logs.contains("Product: Laptop"));
        assertTrue(logs.contains("Quantity: 3"));
    }
}
