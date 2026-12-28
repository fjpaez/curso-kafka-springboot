package com.knowmadmood.kafka.web;

import jakarta.validation.constraints.NotBlank;

/**
 * Petición para enviar un mensaje de forma asíncrona.
 *
 * @param message     contenido del mensaje (obligatorio)
 * @param key         clave opcional de Kafka (determina la partición)
 * @param callbackUrl URL opcional a la que notificar el resultado del envío (webhook)
 */
public record SendAsyncMessageRequest(@NotBlank String message, String key, String callbackUrl) {
}
