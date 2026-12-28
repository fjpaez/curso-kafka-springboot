# curso-kafka-springboot

Proyecto base **Java 25 + Spring Boot 4 + Gradle 9.7.1** para probar un producer y un
consumer de Apache Kafka con Spring Kafka.

## Requisitos

- JDK 21+ para lanzar Gradle (el JDK 25 del toolchain se descarga automáticamente si falta)
- Docker y Docker Compose para el Kafka local
- Puerto `9092` libre (si ya tienes otro Kafka en marcha, páralo o cambia
  `KAFKA_BOOTSTRAP_SERVERS` y el mapeo de puertos de `compose.yaml`)

## Arranque rápido

```bash
docker compose up -d      # Kafka 4.4 en modo KRaft, nodo único, en localhost:9092
./gradlew bootRun         # aplicación en http://localhost:8080
```

Enviar y leer mensajes:

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message": "hola kafka", "key": "demo"}'

curl http://localhost:8080/api/messages
```

## API

| Método | Ruta | Descripción |
| --- | --- | --- |
| `POST` | `/api/messages` | Envía `{"message": "...", "key": "..."}` al topic (síncrono) |
| `POST` | `/api/messages/async` | Envía de forma asíncrona, devuelve `202 Accepted` inmediatamente |
| `GET` | `/api/messages` | Últimos mensajes recibidos por el consumer |
| `GET` | `/actuator/health` | Salud de la aplicación |

### Envío asíncrono

`POST /api/messages/async` acepta un cuerpo opcional con `callbackUrl`:

```bash
curl -X POST http://localhost:8080/api/messages/async \
  -H "Content-Type: application/json" \
  -d '{"message": "hola async", "key": "demo", "callbackUrl": "https://tu-servidor/webhook"}'
```

El endpoint devuelve `202 Accepted` inmediatamente sin esperar al broker. Si se indica `callbackUrl`, se le notifica el resultado (éxito o error) mediante un POST.

## Consumer en batch (lazy-start)

El consumer lee mensajes en **lotes de hasta 10 registros** por poll (`spring.kafka.consumer.max-poll-records=10`) y arranca en **modo lazy**: permanece desactivado hasta que se publica el primer mensaje, momento en el que el producer inicia el contenedor de escucha. Esto evita que el consumer quede ocioso esperando mensajes.

Se procesan los lotes con **3 hilos de concurrencia** (`factory.setConcurrency(3)`).

La configuración relevante está en `application.yml`:

```yaml
spring:
  kafka:
    listener:
      batch-listener: true
    consumer:
      max-poll-records: 10
```

## Configuración

Por defecto: broker `localhost:9092`, topic `curso-kafka-topic`, grupo `curso-kafka-group`.
Se puede cambiar con `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC` (ver `application.yml`).

## Tests

```bash
./gradlew test
```

La guía detallada para agentes está en [AGENTS.md](AGENTS.md).
