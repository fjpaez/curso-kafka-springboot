package com.knowmadmood.kafka.application;

import com.knowmadmood.kafka.domain.model.ConsumedMessage;
import com.knowmadmood.kafka.domain.model.PublishedMessage;
import com.knowmadmood.kafka.domain.port.AsyncMessagePublisher;
import com.knowmadmood.kafka.domain.port.MessagePublisher;
import com.knowmadmood.kafka.domain.port.PublishCallback;
import com.knowmadmood.kafka.domain.port.ReceivedMessageRepository;
import java.util.List;
import org.springframework.stereotype.Service;

/**
 * Casos de uso de mensajería: publicar un mensaje (síncrono y asíncrono) y
 * consultar los recibidos. Depende solo de puertos del dominio, no de Kafka
 * ni de HTTP.
 */
@Service
public class MessageService {

    private final MessagePublisher publisher;
    private final AsyncMessagePublisher asyncPublisher;
    private final ReceivedMessageRepository repository;

    public MessageService(MessagePublisher publisher, AsyncMessagePublisher asyncPublisher,
            ReceivedMessageRepository repository) {
        this.publisher = publisher;
        this.asyncPublisher = asyncPublisher;
        this.repository = repository;
    }

    public PublishedMessage send(String key, String message) {
        return publisher.publish(key, message);
    }

    /**
     * Publica un mensaje de forma asíncrona y notifica el resultado mediante
     * el callback, sin bloquear al llamante.
     */
    public void sendAsync(String key, String message, PublishCallback callback) {
        asyncPublisher.publishAsync(key, message, callback);
    }

    public List<ConsumedMessage> received() {
        return repository.latest();
    }
}
