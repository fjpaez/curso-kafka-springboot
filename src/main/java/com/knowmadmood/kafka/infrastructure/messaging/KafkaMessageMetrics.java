package com.knowmadmood.kafka.infrastructure.messaging;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Registro centralizado de métricas de mensajería Kafka sobre {@link MeterRegistry}.
 * Expone contadores y timers para publicar y consumir mensajes, con etiquetas
 * consistentes (topic, dirección, resultado).
 */
@Component
public class KafkaMessageMetrics {

    private static final Logger log = LoggerFactory.getLogger(KafkaMessageMetrics.class);

    private static final String PUBLISHED_TOTAL = "kafka.messages.published.total";
    private static final String PUBLISH_ERRORS_TOTAL = "kafka.messages.publish.errors.total";
    private static final String PUBLISH_LATENCY = "kafka.messages.publish.latency";
    private static final String CONSUMED_TOTAL = "kafka.messages.consumed.total";
    private static final String CONSUMED_ERRORS_TOTAL = "kafka.messages.consumed.errors.total";
    private static final String CONSUMED_BATCH_SIZE = "kafka.messages.consumed.batch.size";

    private final MeterRegistry registry;

    public KafkaMessageMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    /** Registra un mensaje publicado con éxito. */
    public void incrementPublished(String topic) {
        Counter.builder(PUBLISHED_TOTAL)
                .tag("topic", topic)
                .tag("outcome", "success")
                .register(registry)
                .increment();
    }

    /** Registra un error al publicar un mensaje. */
    public void incrementPublishError(String topic, Throwable error) {
        Counter.builder(PUBLISH_ERRORS_TOTAL)
                .tag("topic", topic)
                .tag("error", error.getClass().getSimpleName())
                .register(registry)
                .increment();
    }

    /**
     * Inicia la medición de latencia de una publicación síncrona.
     * Devuelve una muestra que debe detenerse con {@link #stopPublishLatency(Timer.Sample, String)}.
     */
    public Timer.Sample recordPublishStart(String topic) {
        Timer.builder(PUBLISH_LATENCY)
                .tag("topic", topic)
                .register(registry);
        return Timer.start(registry);
    }

    /** Finaliza el registro de latencia de una publicación síncrona. */
    public void stopPublishLatency(Timer.Sample sample, String topic) {
        Timer timer = Timer.builder(PUBLISH_LATENCY)
                .tag("topic", topic)
                .register(registry);
        sample.stop(timer);
    }

    /** Registra un mensaje consumido. */
    public void incrementConsumed(String topic, int partition) {
        Counter.builder(CONSUMED_TOTAL)
                .tag("topic", topic)
                .tag("partition", String.valueOf(partition))
                .tag("outcome", "success")
                .register(registry)
                .increment();
    }

    /** Registra un error al consumir un mensaje. */
    public void incrementConsumedError(String topic, Throwable error) {
        Counter.builder(CONSUMED_ERRORS_TOTAL)
                .tag("topic", topic)
                .tag("error", error.getClass().getSimpleName())
                .register(registry)
                .increment();
    }

    /** Registra el tamaño de un lote consumido. */
    public void recordConsumedBatchSize(int size) {
        Counter.builder(CONSUMED_BATCH_SIZE)
                .tag("outcome", "success")
                .register(registry)
                .increment(size);
    }
}
