package com.knowmadmood.kafka.domain.port;

import com.knowmadmood.kafka.domain.model.PublishedMessage;

/**
 * Callback de resultado de una publicación asíncrona.
 * El dominio no conoce Spring, Kafka ni HTTP; solo recibe el resultado o el error.
 */
public interface PublishCallback {

    /** Se invoca cuando el broker confirma el envío correctamente. */
    void onSuccess(PublishedMessage published);

    /** Se invoca cuando falla el envío. */
    void onFailure(Throwable error);
}
