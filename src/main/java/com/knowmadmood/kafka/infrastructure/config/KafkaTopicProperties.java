package com.knowmadmood.kafka.infrastructure.config;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Configuración propia de la aplicación para Kafka.
 *
 * @param topic nombre del topic que se usa para el producer y el consumer de ejemplo
 */
@Validated
@ConfigurationProperties(prefix = "app.kafka")
public record KafkaTopicProperties(@NotBlank String topic) {
}
