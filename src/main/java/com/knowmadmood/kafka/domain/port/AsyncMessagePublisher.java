package com.knowmadmood.kafka.domain.port;

import com.knowmadmood.kafka.domain.model.PublishedMessage;

/**
 * Puerto de salida para publicar mensajes de forma asíncrona.
 * Devuelve el control inmediatamente y notifica el resultado mediante un
 * {@link PublishCallback}; no bloquea al llamante esperando al broker.
 */
public interface AsyncMessagePublisher {

    /**
     * Publica un mensaje sin esperar la confirmación del broker.
     *
     * @param key      clave de Kafka (determina la partición, puede ser null)
     * @param message  contenido del mensaje
     * @param callback notificado con el resultado o el error
     */
    void publishAsync(String key, String message, PublishCallback callback);
}
