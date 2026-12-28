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
| `POST` | `/api/messages` | Envía `{"message": "...", "key": "..."}` al topic |
| `GET` | `/api/messages` | Últimos mensajes recibidos por el consumer |
| `GET` | `/actuator/health` | Salud de la aplicación |

## Configuración

Por defecto: broker `localhost:9092`, topic `curso-kafka-topic`, grupo `curso-kafka-group`.
Se puede cambiar con `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC` (ver `application.yml`).

## Tests

```bash
./gradlew test
```

La guía detallada para agentes está en [AGENTS.md](AGENTS.md).
