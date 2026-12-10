package com.kafka.microservices.inventoryservice.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;

import java.time.LocalDateTime;
import java.util.UUID;

@Entity
@Table(name = "processed_messages")
@NoArgsConstructor
@AllArgsConstructor
@Builder
@Getter
public class ProcessedMessage {

    @Id
    @Column(name = "order_id", nullable = false, updatable = false)
    private UUID orderId;

    @Column(name = "processed_at", nullable = false)
    private LocalDateTime processedAt;
}
