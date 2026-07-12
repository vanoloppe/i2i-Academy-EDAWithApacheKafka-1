# i2i Academy - EDA with Apache Kafka

This repository contains the solution for the **Event-Driven Architecture (EDA) with Apache Kafka** homework assignment from i2i Academy.

## Project Overview

The objective of this project is to understand the core principles of Event-Driven Architecture (EDA) and gain hands-on experience by setting up a containerized Apache Kafka broker and building Java-based Producer and Consumer applications.

The application transmits custom Java objects (`AcademicRecord`) across Kafka by serializing them to JSON bytes using Jackson on the Producer side, and deserializing them back on the Consumer side using a custom Kafka Deserializer.

## Theoretical Knowledge

### 1. What is Event-Driven Architecture (EDA), and why do we need it?
Event-Driven Architecture (EDA) is a design paradigm where decoupled systems communicate asynchronously through events, allowing real-time reactivity and high scalability. We need EDA to build loosely coupled, highly responsive microservices that can scale independently and handle high-throughput, real-time data streams.

### 2. Why has Apache Kafka become an industry standard, and what does it do better than its alternatives (e.g., RabbitMQ, ActiveMQ)?
Apache Kafka has become an industry standard due to its log-based, distributed architecture, providing high throughput, durability, and message replayability. Unlike alternatives like RabbitMQ which focus on queue-based message consumption, Kafka treats messages as an append-only log, allowing multiple consumers to read the same stream independently at their own pace. This key difference makes Kafka superior for high-throughput streaming and event sourcing, while RabbitMQ is better suited for complex routing.

## Project Structure

```
.
├── .mvn/                   # Maven Wrapper configuration
├── src/
│   └── main/java/com/i2iacademy/kafka/
│       ├── model/
│       │   └── AcademicRecord.java       # Custom Java object
│       ├── serializer/
│       │   ├── JacksonSerializer.java     # Generic Jackson Serializer
│       │   └── JacksonDeserializer.java   # Generic Jackson Deserializer
│       ├── RecordProducer.java            # Kafka Producer App
│       └── RecordConsumer.java            # Kafka Consumer App
├── docker-compose.yml       # KRaft-based Apache Kafka broker setup
├── mvnw                     # Maven wrapper script
├── mvnw.cmd                 # Maven wrapper script (Windows)
└── pom.xml                  # Maven dependencies configuration
```

## Setup & Running Instructions

### 1. Start the Kafka Broker
Spin up the KRaft-based containerized Apache Kafka broker using Docker Compose:
```bash
docker compose up -d
```
Verify that the container is running:
```bash
docker ps
```

### 2. Run the Consumer Application
Launch the Consumer application, which subscribes to the `academic-records-topic` and polls for incoming records:
```bash
./mvnw compile exec:java -Dexec.mainClass="com.i2iacademy.kafka.RecordConsumer"
```

### 3. Run the Producer Application
In a separate terminal, execute the Producer application to generate and publish 5 custom `AcademicRecord` objects:
```bash
./mvnw compile exec:java -Dexec.mainClass="com.i2iacademy.kafka.RecordProducer"
```

The Consumer console will print the received records deserialized back into Java objects.

---
*Developed by Elif Dalmış as part of the i2i Academy Training Program. Repository: [i2i-Academy-EDAWithApacheKafka-1](https://github.com/vanoloppe/i2i-Academy-EDAWithApacheKafka-1).*
