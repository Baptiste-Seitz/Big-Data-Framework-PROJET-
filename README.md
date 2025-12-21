# Kafka Streaming Mini Pipeline (Producer / Consumers / Kafka UI)

This project is a small, working Kafka streaming pipeline built for a Big Data course project. A Python producer sends JSON events to a Kafka topic (`events`), and two independent Python consumers process the same stream in real time: one applies a simple business filter (ignored vs important events), and the other computes live analytics (count, total, average).

## 1. Project Title & Short Description

**Kafka Streaming Mini Pipeline** — a minimal end-to-end streaming setup using Apache Kafka (via Docker Compose) with a Python producer and two Python consumers.

## 2. Chosen Tool: Apache Kafka

**What Kafka is:** Apache Kafka is a distributed messaging system designed for real-time data streams. Applications can publish messages to topics, and other applications can subscribe and process those messages.

**Why Kafka matters in Big Data:** In Big Data systems, data often arrives continuously (logs, events, clicks, sensor data). Kafka is commonly used to reliably transport and buffer these event streams so downstream applications can process them independently.

**Why Kafka was chosen here:** This project needed a simple, realistic streaming backbone. Kafka is a good fit because it clearly demonstrates producer/consumer decoupling, streaming behavior, and offset management through consumer groups. Also, among all the labs we did during this course of big data framework, Kafka wasn't one of them so we decided to use it for our project to have a better understanding of it and get familiar with it.

## 3. Global Architecture Overview

**Flow:**

Producer → Kafka Topic (`events`) → Consumers (Business Filter + Analytics)

**Roles in this project:**

- **Kafka (broker):** stores the topic (`events`) and the produced messages, and serves them to consumers.
- **Zookeeper:** used by Kafka in this Docker setup to coordinate broker metadata.
- **Kafka UI:** a web interface to inspect the cluster, topics, messages, and offsets.
- **Docker / Docker Compose:** runs Kafka, Zookeeper, and Kafka UI in an isolated and reproducible way.

## 4. Installation & Setup Steps

Assumptions: Docker and Docker Compose are installed.

This project was run in an Ubuntu environment (WSL can be used on Windows).

1) Start the Kafka infrastructure:

```bash
docker compose up -d
```

2) Check containers are running:

```bash
docker ps
```

3) Open Kafka UI:

- URL: `http://localhost:8080`

At the very beginning, seeing **no topics** is expected if the producer has not been executed yet.

## 5. Minimal Working Example (Core of the Project)

### Producer

The producer sends 10 JSON messages to the Kafka topic `events`.

Message structure (as implemented):

```json
{
  "event_id": 1,
  "type": "demo_event",
  "value": 10
}
```

It sends events with `value = i * 10` for `i` from 1 to 10.

Run:

```bash
cd producer
python producer.py
```

### Consumer (Business Filter)

The consumer subscribes to the same topic (`events`) and classifies messages:

- If `value > 50` → printed as **IMPORTANT EVENT**
- Else → printed as **IGNORED EVENT**

Run:

```bash
cd consumer
python consumer.py
```

### Analytics Consumer

A second consumer subscribes to the same topic (`events`) but uses a different consumer group. It computes real-time aggregates across the stream:

- `count` (number of events)
- `total` (sum of `value`)
- `average` (cumulative average)

Run:

```bash
cd consumer-analytics
python consumer_analytics.py
```

### What happens end-to-end

1) Kafka infrastructure runs via Docker Compose.
2) The producer publishes events to topic `events`.
3) Kafka stores the events and tracks offsets.
4) Both consumers read the stream independently (different `group_id`), each applying its own logic.

## 6. Proof of Execution

This repository includes a `screenshots/` folder (add your screenshots there) and a `logs/` folder (add extracted log snippets there).

From the project report (PDF), the proof includes:

- Kafka UI initially showing **no topics** (expected before running the producer).
- Kafka UI showing the cluster **online** and the topic `events` after producing messages.
- Terminal output proving the producer sends messages.
- Terminal output proving the consumer filters events (IGNORED / IMPORTANT).
- Terminal output proving the analytics consumer computes `count`, `total`, and `average`.

## 7. Kafka UI Usage

Kafka UI was used to:

- Confirm the Kafka cluster is reachable (cluster status turns green).
- Check whether the topic `events` exists.
- Verify message count and offsets.

Kafka UI is useful in real pipelines because it gives quick visibility into topics, partitions, offsets, and whether services are connected correctly.

## 8. Problems Encountered & Solutions

### Issue observed

After starting the stack, Kafka UI showed an infinite loading behavior and could not connect to the broker. The report includes errors like:

- `TimeoutException: Timed out waiting for a node assignment`
- `Error while creating AdminClient for Cluster local-kafka`

Important note from the report: Kafka and Zookeeper were running, and the Python producer could still send messages. So the issue was not “Kafka is down”, but **how Kafka was exposed to other Docker containers**.

### Root cause (simple explanation)

Kafka has two different connectivity contexts:

- **External (host):** used by Python scripts on the host, e.g. `localhost:9092`
- **Internal (Docker network):** used by Kafka UI (inside Docker), where `localhost` does not mean the host machine

Kafka UI is a Docker container, so it must connect to Kafka using the Docker network address (the container name), not `localhost`.

### Fix applied (best practice)

The solution was to configure two listeners in `docker-compose.yml`:

- `INTERNAL://kafka:29092` for Docker containers
- `EXTERNAL://localhost:9092` for the host (Python)

Kafka UI is configured to use the internal bootstrap server:

- `KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092`

Then restart cleanly:

```bash
docker compose down -v
docker compose up -d
```

After that:

- Kafka UI can connect (cluster is green / no infinite loader)
- Topics appear after rerunning the producer

## 9. How This Fits in a Big Data Ecosystem

In a real Big Data architecture, Kafka is commonly used as the “stream backbone” and connects to processing and storage tools such as:

- **Spark Streaming** or **Flink** to do real-time transformations and analytics
- **HDFS / Data Lake** to persist raw or processed events
- **Monitoring / observability tools** to track lag, throughput, failures, and consumer health

This project is intentionally minimal, but it follows the same pattern: Kafka ingests events, and multiple downstream applications consume the same stream independently.

## 10. My Setup Notes (Mandatory Section)

The main challenge during setup was **Kafka UI not connecting to the Kafka broker** even though Kafka and Zookeeper were running.

My debugging process (from the project report):

1) I confirmed the producer could send messages to `localhost:9092`, so Kafka was not “down”.
2) I read the Kafka UI error messages:
   - `TimeoutException: Timed out waiting for a node assignment`
   - `Error while creating AdminClient for Cluster local-kafka`
3) I realized Kafka UI runs inside Docker, so `localhost` is not the right address from that context.
4) I fixed the configuration by adding **internal/external listeners** and pointing Kafka UI to `kafka:29092`.
5) I restarted the stack with `docker compose down -v` and `docker compose up -d`, then rechecked Kafka UI.

This was a useful lesson: in containerized environments, connectivity issues often come from advertised listeners / wrong network context (host vs Docker network), not from the application logic itself.

