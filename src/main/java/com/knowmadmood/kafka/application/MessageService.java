package com.knowmadmood.kafka.application;

import com.knowmadmood.kafka.domain.model.ConsumedMessage;
import com.knowmadmood.kafka.domain.model.PublishedMessage;
import com.knowmadmood.kafka.domain.port.MessagePublisher;
import com.knowmadmood.kafka.domain.port.ReceivedMessageRepository;
import java.util.List;
import org.springframework.stereotype.Service;

/**
 * Casos de uso de mensajería: publicar un mensaje y consultar los recibidos.
 * Depende solo de puertos del dominio, no de Kafka ni de HTTP.
 */
@Service
public class MessageService {

    private final MessagePublisher publisher;
    private final ReceivedMessageRepository repository;

    public MessageService(MessagePublisher publisher, ReceivedMessageRepository repository) {
        this.publisher = publisher;
        this.repository = repository;
    }

    public PublishedMessage send(String key, String message) {
        return publisher.publish(key, message);
    }

    public List<ConsumedMessage> received() {
        return repository.latest();
    }
}
