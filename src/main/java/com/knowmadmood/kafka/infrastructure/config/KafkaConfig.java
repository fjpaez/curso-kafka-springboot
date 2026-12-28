package com.knowmadmood.kafka.infrastructure.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declara el topic de ejemplo. Spring Boot lo crea automáticamente en el broker
 * al arrancar la aplicación (a través de {@code KafkaAdmin}) si no existe.
 */
@Configuration
@EnableConfigurationProperties(KafkaTopicProperties.class)
public class KafkaConfig {

    @Bean
    NewTopic cursoKafkaTopic(KafkaTopicProperties properties) {
        return TopicBuilder.name(properties.topic())
                .partitions(1)
                .replicas(1)
                .build();
    }
}
