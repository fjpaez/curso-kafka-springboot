package com.knowmadmood.kafka.infrastructure.messaging;

import com.knowmadmood.kafka.domain.model.ConsumedMessage;
import com.knowmadmood.kafka.domain.port.ReceivedMessageRepository;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.springframework.stereotype.Component;

/**
 * Adaptador en memoria de {@link ReceivedMessageRepository}: guarda los últimos
 * mensajes consumidos para poder consultarlos por HTTP mientras se prueba el consumer.
 */
@Component
public class InMemoryReceivedMessageRepository implements ReceivedMessageRepository {

    private static final int MAX_MESSAGES = 100;

    private final Deque<ConsumedMessage> messages = new ConcurrentLinkedDeque<>();

    @Override
    public void add(ConsumedMessage message) {
        messages.addFirst(message);
        while (messages.size() > MAX_MESSAGES) {
            messages.removeLast();
        }
    }

    @Override
    public List<ConsumedMessage> latest() {
        return new ArrayList<>(messages);
    }
}
