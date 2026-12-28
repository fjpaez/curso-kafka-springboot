package com.knowmadmood.kafka.web;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestTemplate;

/**
 * Configuración de clientes HTTP. Expone un {@link RestTemplate} para que los
 * adaptadores de entrada puedan notificar callbacks (webhooks) tras el envío
 * asíncrono de mensajes.
 */
@Configuration
public class RestTemplateConfig {

    @Bean
    public RestTemplate restTemplate() {
        return new RestTemplate();
    }
}
