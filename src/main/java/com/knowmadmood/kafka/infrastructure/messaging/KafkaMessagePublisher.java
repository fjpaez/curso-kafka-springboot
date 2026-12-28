package com.knowmadmood.kafka.infrastructure.messaging;

import com.knowmadmood.kafka.domain.model.PublishedMessage;
import com.knowmadmood.kafka.domain.port.MessagePublisher;
import com.knowmadmood.kafka.infrastructure.config.KafkaTopicProperties;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

/**
 * Adaptador de salida: implementa {@link MessagePublisher} sobre Kafka,
 * esperando la confirmación del broker con un timeout acotado.
 * Registra métricas de publicación (contador, errores y latencia).
 */
@Component
public class KafkaMessagePublisher implements MessagePublisher {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessagePublisher.class);
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTopicProperties topicProperties;
    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final KafkaMessageMetrics metrics;

    public KafkaMessagePublisher(KafkaTemplate<String, String> kafkaTemplate,
            KafkaTopicProperties topicProperties, KafkaListenerEndpointRegistry listenerRegistry,
            KafkaMessageMetrics metrics) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicProperties = topicProperties;
        this.listenerRegistry = listenerRegistry;
        this.metrics = metrics;
    }

    @Override
    public PublishedMessage publish(String key, String message) {
        Timer.Sample sample = metrics.recordPublishStart(topicProperties.topic());
        try {
            SendResult<String, String> result = kafkaTemplate
                    .send(topicProperties.topic(), key, message)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            var metadata = result.getRecordMetadata();
            log.info("Mensaje enviado a topic={} partition={} offset={}",
                    metadata.topic(), metadata.partition(), metadata.offset());
            metrics.incrementPublished(metadata.topic());
            listenerRegistry.getListenerContainer("autostart").start();
            return new PublishedMessage(metadata.topic(), metadata.partition(), metadata.offset());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            metrics.incrementPublishError(topicProperties.topic(), ex);
            throw new IllegalStateException("Envío a Kafka interrumpido", ex);
        } catch (ExecutionException | TimeoutException ex) {
            metrics.incrementPublishError(topicProperties.topic(), ex);
            throw new IllegalStateException("No se pudo enviar el mensaje a Kafka", ex);
        } finally {
            metrics.stopPublishLatency(sample, topicProperties.topic());
        }
    }
}
