# Kafka REST Demo (Spring Boot + Gradle)

A minimal Spring Boot (Java 17) application that:

- **Publishes** to a Kafka topic when a REST endpoint is called
- **Consumes (polls)** messages from a Kafka topic when a different REST endpoint is called

## Prerequisites

- Java 17+
- Kafka running at `localhost:9092`

## Configure

Edit `src/main/resources/application.yml` to point at your Kafka bootstrap server.

## Build & Run

```bash
./gradlew clean build
./gradlew bootRun
```

> If you don't have the Gradle wrapper in this zip, you can run with your local Gradle:
>
> ```bash
> gradle clean build
> gradle bootRun
> ```

## Endpoints

### Publish

`POST /api/kafka/publish`

Example:

```bash
curl -X POST http://localhost:8080/api/kafka/publish   -H "Content-Type: application/json"   -d '{"topic":"demo-topic","key":"k1","message":"Hello Kafka!"}'
```

### Consume (on-demand polling)

`GET /api/kafka/consume?topic=demo-topic&max=5&pollMs=2000`

Example:

```bash
curl "http://localhost:8080/api/kafka/consume?topic=demo-topic&max=5&pollMs=2000"
```

## Notes

- Consumption is **on-demand**: it only polls Kafka when `/consume` is called.
- Offsets are committed synchronously after records are received.
