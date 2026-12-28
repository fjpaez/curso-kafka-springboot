package com.knowmadmood.kafka.web;

import com.knowmadmood.kafka.application.MessageService;
import com.knowmadmood.kafka.domain.model.ConsumedMessage;
import jakarta.validation.Valid;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Adaptador de entrada HTTP: expone los casos de uso de {@link MessageService}
 * para probar el producer y el consumer.
 */
@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private final MessageService messageService;

    public MessageController(MessageService messageService) {
        this.messageService = messageService;
    }

    /** Envía un mensaje al topic y devuelve topic, partición y offset asignados. */
    @PostMapping
    public SentMessage send(@Valid @RequestBody SendMessageRequest request) {
        return SentMessage.from(messageService.send(request.key(), request.message()));
    }

    /** Devuelve los últimos mensajes recibidos por el consumer (más recientes primero). */
    @GetMapping
    public List<ConsumedMessage> received() {
        return messageService.received();
    }
}
