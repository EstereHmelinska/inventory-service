package com.kafka.microservices.inventoryservice.config;

import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * Configures error handling for Kafka consumers.
 * Retries retryable message processing failures twice with a one-second delay.
 * Logs and skips messages that cannot be deserialized.
 */

@Configuration
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<?,?>kafkaTemplate) {

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,(record, exception)-> {
            log.error("Moving failed message from topic {} partition {} offset {} to DLT",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    exception
            );
            return new TopicPartition("order-created.DLT",
                    record.partition());
        });

        DefaultErrorHandler defaultErrorHandler = new DefaultErrorHandler(
                        recoverer, new FixedBackOff(1000L, 3L)
        );
        defaultErrorHandler.addNotRetryableExceptions(IllegalArgumentException.class); //so we don't retry invalid quantity exceptions
        return defaultErrorHandler;
    }
}