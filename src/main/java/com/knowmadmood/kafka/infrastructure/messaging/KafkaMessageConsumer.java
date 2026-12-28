package com.knowmadmood.kafka.infrastructure.messaging;

import com.knowmadmood.kafka.domain.model.ConsumedMessage;
import com.knowmadmood.kafka.domain.port.ReceivedMessageRepository;
import java.time.Instant;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Adaptador de entrada: escucha el topic configurado, registra cada mensaje
 * y lo guarda en el repositorio para consultarlo por HTTP.
 */
@Component
public class KafkaMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessageConsumer.class);

    private final ReceivedMessageRepository repository;

    public KafkaMessageConsumer(ReceivedMessageRepository repository) {
        this.repository = repository;
    }

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        log.info("Mensaje recibido de topic={} partition={} offset={} key={} value={}",
                record.topic(), record.partition(), record.offset(), record.key(), record.value());
        repository.add(new ConsumedMessage(
                record.key(), record.value(), record.partition(), record.offset(), Instant.now()));
    }
}
