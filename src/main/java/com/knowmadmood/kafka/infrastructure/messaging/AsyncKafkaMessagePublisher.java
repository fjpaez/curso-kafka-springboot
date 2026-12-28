package com.knowmadmood.kafka.infrastructure.messaging;

import com.knowmadmood.kafka.domain.model.PublishedMessage;
import com.knowmadmood.kafka.domain.port.AsyncMessagePublisher;
import com.knowmadmood.kafka.domain.port.PublishCallback;
import com.knowmadmood.kafka.infrastructure.config.KafkaTopicProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Adaptador de salida asíncrono: publica sobre Kafka sin bloquear y notifica
 * el resultado mediante {@link PublishCallback} cuando el broker responde.
 * Registra métricas de publicación asíncrona (contador y errores).
 */
@Component
public class AsyncKafkaMessagePublisher implements AsyncMessagePublisher {

    private static final Logger log = LoggerFactory.getLogger(AsyncKafkaMessagePublisher.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTopicProperties topicProperties;
    private final KafkaMessageMetrics metrics;

    public AsyncKafkaMessagePublisher(KafkaTemplate<String, String> kafkaTemplate,
            KafkaTopicProperties topicProperties, KafkaMessageMetrics metrics) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicProperties = topicProperties;
        this.metrics = metrics;
    }

    @Override
    public void publishAsync(String key, String message, PublishCallback callback) {
        kafkaTemplate.send(topicProperties.topic(), key, message)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Error enviando mensaje asíncrono a Kafka", ex);
                        metrics.incrementPublishError(topicProperties.topic(), ex);
                        callback.onFailure(ex);
                        return;
                    }
                    var metadata = result.getRecordMetadata();
                    log.info("Mensaje enviado asíncronamente a topic={} partition={} offset={}",
                            metadata.topic(), metadata.partition(), metadata.offset());
                    metrics.incrementPublished(metadata.topic());
                    callback.onSuccess(
                            new PublishedMessage(metadata.topic(), metadata.partition(), metadata.offset()));
                });
    }
}
