package com.knowmadmood.kafka.web;

import com.knowmadmood.kafka.application.MessageService;
import com.knowmadmood.kafka.domain.model.ConsumedMessage;
import com.knowmadmood.kafka.domain.model.PublishedMessage;
import com.knowmadmood.kafka.domain.port.PublishCallback;
import jakarta.validation.Valid;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

/**
 * Adaptador de entrada HTTP: expone los casos de uso de {@link MessageService}
 * para probar el producer y el consumer.
 */
@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private final MessageService messageService;
    private final RestTemplate restTemplate;

    public MessageController(MessageService messageService, RestTemplate restTemplate) {
        this.messageService = messageService;
        this.restTemplate = restTemplate;
    }

    /** Envía un mensaje al topic y devuelve topic, partición y offset asignados. */
    @PostMapping
    public SentMessage send(@Valid @RequestBody SendMessageRequest request) {
        return SentMessage.from(messageService.send(request.key(), request.message()));
    }

    /**
     * Envía un mensaje de forma asíncrona y devuelve inmediatamente
     * {@code 202 Accepted}. Si se indica {@code callbackUrl}, se le notifica el
     * resultado del envío mediante un POST con el topic, partición y offset.
     */
    @PostMapping("/async")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public void sendAsync(@Valid @RequestBody SendAsyncMessageRequest request) {
        PublishCallback callback = new PublishCallback() {
            @Override
            public void onSuccess(PublishedMessage published) {
                if (request.callbackUrl() != null && !request.callbackUrl().isBlank()) {
                    restTemplate.postForEntity(request.callbackUrl(), published, Void.class);
                }
            }

            @Override
            public void onFailure(Throwable error) {
                if (request.callbackUrl() != null && !request.callbackUrl().isBlank()) {
                    restTemplate.postForEntity(request.callbackUrl(), error.getMessage(), Void.class);
                }
            }
        };
        messageService.sendAsync(request.key(), request.message(), callback);
    }

    /** Devuelve los últimos mensajes recibidos por el consumer (más recientes primero). */
    @GetMapping
    public List<ConsumedMessage> received() {
        return messageService.received();
    }
}
