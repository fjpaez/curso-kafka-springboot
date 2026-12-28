package com.knowmadmood.kafka.domain.port;

import com.knowmadmood.kafka.domain.model.PublishedMessage;

/**
 * Puerto de salida para publicar mensajes en el broker.
 * La infraestructura decide cómo (Kafka, otro broker o una implementación de prueba).
 */
public interface MessagePublisher {

    PublishedMessage publish(String key, String message);
}
