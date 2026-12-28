package com.knowmadmood.kafka.domain.model;

import java.time.Instant;

/**
 * Mensaje recibido por el consumer, con sus metadatos de Kafka.
 */
public record ConsumedMessage(String key, String payload, int partition, long offset, Instant receivedAt) {
}
