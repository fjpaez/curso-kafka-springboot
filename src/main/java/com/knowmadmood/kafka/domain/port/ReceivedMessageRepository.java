package com.knowmadmood.kafka.domain.port;

import com.knowmadmood.kafka.domain.model.ConsumedMessage;
import java.util.List;

/**
 * Puerto para almacenar y consultar los mensajes recibidos por el consumer.
 */
public interface ReceivedMessageRepository {

    void add(ConsumedMessage message);

    List<ConsumedMessage> latest();
}
