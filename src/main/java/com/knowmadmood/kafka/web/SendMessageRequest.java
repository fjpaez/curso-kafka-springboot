package com.knowmadmood.kafka.web;

import jakarta.validation.constraints.NotBlank;

/**
 * Petición para enviar un mensaje al topic.
 *
 * @param message contenido del mensaje (obligatorio)
 * @param key     clave opcional de Kafka (determina la partición)
 */
public record SendMessageRequest(@NotBlank String message, String key) {
}
