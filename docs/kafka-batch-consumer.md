# Batch Listener de Kafka con Consumer Lazy-Start

Documenta los cambios realizados sobre el consumer y producer de Apache Kafka en este proyecto Spring Boot 4 + Java 25.

## Resumen de cambios

| Commit | Tipo | Descripción |
|--------|------|-------------|
| `309672e` | feat | Publisher asíncrono con callback para Kafka |
| `5fec8fa` | feat | Batch listener con `max.poll.records=10` |
| `365f8cd` | fix | Habilitar `batch-listener` en Spring Kafka |
| `6f20ded` | fix | Configurar `ConcurrentKafkaListenerContainerFactory` en modo batch |
| `fe9463d` | feat | Consumer batch lazy-start con concurrencia |
| `c9795d3` | style | Ordenar importaciones |

---

## 1. Publisher asíncrono con callback

Permite enviar mensajes a Kafka sin bloquear al llamante, notificando el resultado mediante un callback.

### Nuevos puertos de dominio (`domain.port`)

**`PublishCallback.java`** — Interfaz funcional del dominio con dos métodos:
- `onSuccess(PublishedMessage)` — se invoca cuando el broker confirma el envío
- `onFailure(Throwable)` — se invoca cuando falla el envío

El dominio no depende de Spring, Kafka ni HTTP.

**`AsyncMessagePublisher.java`** — Puerto de salida asíncrono:
- `publishAsync(String key, String message, PublishCallback callback)` — publica sin esperar al broker

### Adaptador de infraestructura (`infrastructure.messaging`)

**`AsyncKafkaMessagePublisher.java`** — Implementa `AsyncMessagePublisher` sobre `KafkaTemplate`. Usa `CompletableFuture.whenComplete()` (no `addCallback`, ya que en Spring Boot 4 `KafkaTemplate.send()` retorna `CompletableFuture`). Notifica éxito o fallo al callback.

### Caso de uso (`application`)

**`MessageService.sendAsync(key, message, callback)`** — Delegó en `AsyncMessagePublisher.publishAsync`.

### Endpoint HTTP (`web`)

**`POST /api/messages/async`** — Devuelve `202 Accepted` inmediatamente. Acepta un `callbackUrl` opcional al que se notifica el resultado (éxito o error) mediante `RestTemplate`.

**`SendAsyncMessageRequest.java`** — DTO con `message` (obligatorio), `key` (opcional) y `callbackUrl` (opcional).

**`RestTemplateConfig.java`** — Bean `RestTemplate` para notificar webhooks.

---

## 2. Batch listener con `max.poll.records=10`

El consumer lee mensajes en lotes de hasta 10 registros por poll, reduciendo la sobrecarga de llamadas al broker.

### Configuración (`application.yml`)

```yaml
spring:
  kafka:
    listener:
      batch-listener: true
    consumer:
      max-poll-records: 10
```

- `spring.kafka.listener.batch-listener: true` — activa el modo batch en el contenedor de escucha
- `spring.kafka.consumer.max-poll-records: 10` — el broker envía hasta 10 registros por poll

### Consumer (`infrastructure.messaging`)

**`KafkaMessageConsumer.java`** — El `@KafkaListener` ahora recibe `List<ConsumerRecord<String, String>>` en lugar de un solo `ConsumerRecord`. Itera el lote, guarda cada mensaje en el repositorio y loguea cuántos se procesaron.

### Correcciones necesarias (`infrastructure.config`)

**`KafkaListenerConfig.java`** — Define un bean `ConcurrentKafkaListenerContainerFactory<String, String>` con `setBatchListener(true)`. Sin esto, Spring Boot no aplica el modo batch y se produce un `ClassCastException` al intentar tratar cada elemento del lote como un registro individual.

---

## 3. Consumer lazy-start con concurrencia (commit `fe9463d`)

El consumer arranca desactivado y solo comienza a consumir al publicarse el primer mensaje.

### `KafkaMessageConsumer.java`

```java
@KafkaListener(id="autostart", autoStartup = "false", topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
```

- `id="autostart"` — identificador del contenedor de escucha para poder referenciarlo desde el publisher
- `autoStartup = "false"` — el consumer no arranca automáticamente con la aplicación

### `KafkaListenerConfig.java`

```java
factory.setBatchListener(true);
factory.setConcurrency(3); // Número de hilos para procesar mensajes en paralelo
```

- `setConcurrency(3)` — 3 hilos consumen los lotes en paralelo, mejorando el throughput

### `KafkaMessagePublisher.java`

Después de enviar un mensaje correctamente, el publisher inicia el contenedor del consumer:

```java
listenerRegistry.getListenerContainer("autostart").start();
```

Esto implementa un **consumer lazy-start**: el consumo de mensajes solo comienza cuando hay al menos un mensaje publicado, evitando que el consumer quede ocioso esperando mensajes que nunca llegan.

---

## Flujo de extremo a extremo

1. La aplicación arranca; el consumer está **desactivado** (`autoStartup=false`).
2. Se publica un mensaje mediante `POST /api/messages` o `POST /api/messages/async`.
3. `KafkaMessagePublisher.publish()` envía el mensaje al broker y, al confirmarse, llama a `listenerRegistry.getListenerContainer("autostart").start()`.
4. El consumer se activa y comienza a leer lotes de hasta 10 mensajes (`max-poll-records=10`) con 3 hilos de concurrencia.
5. Cada mensaje del lote se guarda en `InMemoryReceivedMessageRepository` y puede consultarse mediante `GET /api/messages`.

---

## Cómo probar

### Arranque

```bash
docker compose up -d      # Kafka 4.4 KRaft en localhost:9092
./gradlew bootRun         # Aplicación en http://localhost:8080
```

### Enviar mensajes (síncrono)

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message": "hola kafka", "key": "demo"}'
```

### Enviar mensajes (asíncrono, respuesta inmediata 202)

```bash
curl -X POST http://localhost:8080/api/messages/async \
  -H "Content-Type: application/json" \
  -d '{"message": "hola async", "key": "demo", "callbackUrl": "https://tu-servidor/webhook"}'
```

### Consultar mensajes recibidos

```bash
curl http://localhost:8080/api/messages
```

### Salud de la aplicación

```bash
curl http://localhost:8080/actuator/health
```

---

## Notas de arquitectura

- **Dominio libre de Spring/Kafka/HTTP**: `PublishCallback` y `AsyncMessagePublisher` son interfaces del dominio sin dependencias externas.
- **Inyección por constructor**: ninguna clase usa `@Autowired` en campos.
- **Arquitectura en capas**: `web` → `application` → `domain`; `infrastructure` implementa los puertos de `domain`.
- **Serialización**: `StringSerializer`/`StringDeserializer` para clave y valor.
- **Timeouts acotados**: el publisher síncrono espera como máximo 10 segundos (`SEND_TIMEOUT_SECONDS`).
