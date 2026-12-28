# AGENTS.md

Guía para agentes de IA (y personas) que trabajen en este repositorio.

## Qué es este proyecto

Proyecto base de **Java 25 + Spring Boot 4 + Gradle** para practicar un **producer**
y un **consumer** de Apache Kafka con Spring Kafka. La aplicación expone una API HTTP
mínima: un POST envía un mensaje al topic y un GET devuelve lo que ha recibido el
consumer.

## Stack y versiones

| Pieza | Versión |
| --- | --- |
| Java | 25 (toolchain de Gradle; se descarga sola vía foojay si no está instalada) |
| Spring Boot | 4.2.1 (BOM de Spring y starters) |
| Gradle | 9.7.1 mediante wrapper (`./gradlew`) |
| Apache Kafka | imagen Docker `apache/kafka:4.4.0` (KRaft, nodo único) |
| Spring Kafka | gestionado por el BOM de Spring Boot |

Dependencias: `spring-boot-starter-kafka`, `spring-boot-starter-webmvc`,
`spring-boot-starter-actuator`, `spring-boot-starter-validation` y sus starters de test.

## Estructura

```
.
├── AGENTS.md
├── README.md
├── build.gradle              # build Gradle (Groovy DSL)
├── settings.gradle           # nombre del proyecto + resolver de toolchains foojay
├── compose.yaml              # Kafka local (KRaft, nodo único) en Docker
├── gradle/wrapper/           # wrapper de Gradle 9.7.1
├── gradlew, gradlew.bat
└── src
    ├── main
    │   ├── java/com/knowmadmood/kafka
    │   │   ├── CursoKafkaSpringbootApplication.java
    │   │   ├── domain                          # capa de dominio (sin Spring, Kafka ni HTTP)
    │   │   │   ├── model
    │   │   │   │   ├── ConsumedMessage.java     # mensaje recibido con metadatos
    │   │   │   │   └── PublishedMessage.java    # confirmación de envío
    │   │   │   └── port
    │   │   │       ├── MessagePublisher.java    # puerto de salida
    │   │   │       └── ReceivedMessageRepository.java
    │   │   ├── application                     # capa de aplicación (casos de uso)
    │   │   │   └── MessageService.java
    │   │   ├── infrastructure                  # capa de infraestructura (adaptadores)
    │   │   │   ├── config
    │   │   │   │   ├── KafkaConfig.java         # bean NewTopic
    │   │   │   │   └── KafkaTopicProperties.java # app.kafka.topic (validado)
    │   │   │   └── messaging
    │   │   │       ├── KafkaMessagePublisher.java          # KafkaTemplate
    │   │   │       ├── KafkaMessageConsumer.java           # @KafkaListener
    │   │   │       └── InMemoryReceivedMessageRepository.java # últimos 100 en memoria
    │   │   └── web                             # capa de presentación HTTP
    │   │       ├── MessageController.java       # POST/GET /api/messages
    │   │       ├── SendMessageRequest.java
    │   │       └── SentMessage.java
    │   └── resources/application.yml
    └── test/java/com/knowmadmood/kafka/CursoKafkaSpringbootApplicationTests.java
```

## Comandos habituales

```bash
# Compilar y ejecutar los tests
./gradlew build

# Solo compilar
./gradlew compileJava

# Arrancar la aplicación (necesita Kafka en marcha)
./gradlew bootRun

# Levantar / parar Kafka local
docker compose up -d
docker compose down        # añade -v para borrar los datos del broker
```

En Windows usa `gradlew.bat` si no tienes shell compatible.

## Probarlo de punta a punta

1. `docker compose up -d` y espera a que el healthcheck de Kafka esté sano
   (`docker compose ps`).
2. `./gradlew bootRun`.
3. Enviar un mensaje:

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message": "hola kafka", "key": "demo"}'
# -> {"topic":"demo-topic","partition":0,"offset":0}
```

4. Consultar lo recibido por el consumer:

```bash
curl http://localhost:8080/api/messages
```

5. Salud de la app: `curl http://localhost:8080/actuator/health`.

También puedes inspeccionar el topic con las herramientas del contenedor:

```bash
docker exec -it curso-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic demo-topic --from-beginning
```

## Configuración

Todo en `src/main/resources/application.yml`; se puede sobrescribir por entorno:

| Variable / propiedad | Por defecto | Uso |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` (`spring.kafka.bootstrap-servers`) | `localhost:9092` | brokers |
| `KAFKA_TOPIC` (`app.kafka.topic`) | `demo-topic` | topic de producer/consumer |
| `spring.kafka.consumer.group-id` | `curso-kafka-group` | grupo del consumer |

El topic se crea automáticamente al arrancar (bean `NewTopic` + `KafkaAdmin`).
Serialización: `StringSerializer`/`StringDeserializer` para clave y valor.
No versiones secretos ni credenciales en `application.yml`; usa variables de entorno.

## Convenciones de código y arquitectura

- Arquitectura en capas (mínimo 3) con dependencias hacia dentro:
  `web` → `application` → `domain`; `infrastructure` implementa los puertos de `domain`.
  El dominio no depende de Spring, Kafka ni HTTP.
- Aplica SOLID siempre: una responsabilidad por clase (SRP), extensión sin modificar
  (OCP), implementaciones intercambiables de los puertos (LSP), interfaces pequeñas y
  específicas (ISP) e inversión de dependencias (DIP): las capas altas dependen de
  abstracciones (`domain.port`), nunca de Kafka ni de detalles de infraestructura.
- Inyección por constructor, sin campos `@Autowired`.
- `record` para DTOs y propiedades inmutables; configuración con
  `@ConfigurationProperties` validada (`KafkaTopicProperties`).
- Logs con SLF4J; no loguees secretos ni configuración sensible.
- Timeouts acotados en operaciones contra Kafka (`KafkaMessagePublisher`, 10 s).
- Mantén el estilo y la indentación del código existente.

## Tests

- `./gradlew test` ejecuta `CursoKafkaSpringbootApplicationTests` (carga de contexto).
- El test no necesita un broker real: si no hay Kafka en `localhost:9092`, el listener
  reintenta en segundo plano y el contexto arranca igualmente.
- Para pruebas de integración con Kafka usa el starter `spring-boot-starter-kafka-test`
  (`@EmbeddedKafka`) en lugar de apuntar a un broker real.

## Reglas para agentes

- Ejecuta `./gradlew build` antes de dar por terminado un cambio y pega la salida real.
- No modifiques `gradle/wrapper/` a mano ni cambies las versiones del stack sin
  justificarlo y actualizar este AGENTS.md.
- No añadas dependencias sin comprobar que el BOM de Spring Boot no las gestiona ya.
- Los artefactos de build (`build/`, `.gradle/`) están ignorados por git; no los toques.
