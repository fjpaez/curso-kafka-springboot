package com.knowmadmood.kafka.infrastructure.messaging;

import com.knowmadmood.kafka.domain.model.ConsumedMessage;
import com.knowmadmood.kafka.domain.port.ReceivedMessageRepository;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Adaptador de entrada: escucha el topic configurado en modo batch (máximo
 * {@code max.poll.records} mensajes por poll), registra cada mensaje del lote
 * y lo guarda en el repositorio para consultarlo por HTTP.
 * Registra métricas de consumo (contador, errores y tamaño de lote).
 */
@Component
public class KafkaMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessageConsumer.class);

    private final ReceivedMessageRepository repository;
    private final KafkaMessageMetrics metrics;

    public KafkaMessageConsumer(ReceivedMessageRepository repository, KafkaMessageMetrics metrics) {
        this.repository = repository;
        this.metrics = metrics;
    }

    @KafkaListener(id="autostart", autoStartup = "false", topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(List<ConsumerRecord<String, String>> records) {
        int received = 0;
        for (var record : records) {
            try {
                log.info("Mensaje recibido de topic={} partition={} offset={} key={} value={}",
                        record.topic(), record.partition(), record.offset(), record.key(), record.value());
                repository.add(new ConsumedMessage(
                        record.key(), record.value(), record.partition(), record.offset(), Instant.now()));
                metrics.incrementConsumed(record.topic(), record.partition());
                received++;
            } catch (Throwable error) {
                metrics.incrementConsumedError(record.topic(), error);
                log.error("Error procesando mensaje de topic={} partition={} offset={}",
                        record.topic(), record.partition(), record.offset(), error);
            }
        }
        metrics.recordConsumedBatchSize(received);
        log.info("Lote procesado: {} mensaje(s) guardados", received);
    }
}
