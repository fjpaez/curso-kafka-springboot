package com.knowmadmood.kafka.domain.model;

/**
 * Confirmación del broker para un mensaje publicado.
 */
public record PublishedMessage(String topic, int partition, long offset) {
}
