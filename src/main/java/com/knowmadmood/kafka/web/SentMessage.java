package com.knowmadmood.kafka.web;

import com.knowmadmood.kafka.domain.model.PublishedMessage;

/**
 * Confirmación del broker para un mensaje enviado.
 */
public record SentMessage(String topic, int partition, long offset) {

    public static SentMessage from(PublishedMessage published) {
        return new SentMessage(published.topic(), published.partition(), published.offset());
    }
}
