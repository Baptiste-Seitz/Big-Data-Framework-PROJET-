Kafka Streaming Mini-Pipeline
Project Description
This project aims to deploy a mini real-time streaming data processing pipeline using Apache Kafka. It simulates a continuous data flow (e.g., e-commerce or IoT events), from production to consumption, all orchestrated via Docker and visualized with Kafka UI.

The goal is to demonstrate the ability to:
Configure a containerized Big Data environment
Implement a minimal working example of a Kafka producer/consumer
Document encountered problems and solutions

Chosen Tool
Apache Kafka (with Zookeeper)
Kafka UI (web visualization interface)

Why This Choice?
Kafka is the industry-standard solution for real-time stream processing, widely used for its reliability, scalability, and low latency. It naturally integrates into a modern Big Data ecosystem (data lakes, stream processing, analytics).
In this project, Kafka allows for easy simulation of a streaming pipeline with a producer and consumer, while providing good visibility via Kafka UI.

Installation Steps Performed

////////////////// A REMPLIR //////////////////////


Minimal Working Example
1. Launch the infrastructure

////////////////// A REMPLIR //////////////////////

2. Create a Kafka topic

////////////////// A REMPLIR //////////////////////

3. Run the consumer (listens for messages)

////////////////// A REMPLIR //////////////////////

4. Run the producer (sends events)

////////////////// A REMPLIR //////////////////////.

Execution Proof
Screenshots (to be added in /screenshots)
01-docker-running.png – Docker Desktop with active containers

02-containers-up.png – Output of docker ps

03-kafka-ui-topic.png – Kafka UI interface showing the events topic

04-producer.png – Producer terminal in execution

05-consumer.png – Consumer terminal displaying messages

Logs (to be copied here after execution)
text
[PRODUCER LOGS]
...
[CONSUMER LOGS]
...



Kafka in the Big Data Ecosystem
Kafka plays the role of a distributed messaging system and event bus in a Big Data architecture.
It enables:
Real-time ingestion: collection of data streams from various sources (sensors, logs, applications)
Decoupling: separation between data producers and consumers
Integration: interface with tools like Spark Streaming, Flink, or databases (via Kafka Connect)

Temporary storage: data is retained in topics with configurable retention
In a complete pipeline, Kafka is often the first step before stream/batch processing and storage in a data lake (S3, HDFS) or data warehouse.

Challenges Encountered and Solutions

////////////////// A REMPLIR //////////////////////

My Setup Notes


////////////////// A REMPLIR //////////////////////

Problem: (Briefly describe the issue, e.g., "Unable to launch Kafka Broker: Zookeeper connection error")
Logs/Screenshots:

text
[Include log snippet or error screenshot here]
Resolution Process:

I checked Zookeeper logs with docker logs zookeeper.

I noticed the broker was attempting to connect before Zookeeper was ready.

I added a depends_on dependency and a healthcheck in docker-compose.yml.

After restarting, the services launched correctly.

Lesson learned: In a containerized environment, service startup order and availability delays are critical. It's necessary to implement wait mechanisms or health checks.

Repository Structure
text
kafka-streaming-mini-pipeline/
├── docker-compose.yml
├── README.md
├── producer/
│   ├── producer.py
│   └── requirements.txt
├── consumer/
│   ├── consumer.py
│   └── requirements.txt
├── data/
│   └── sample_events.json
├── screenshots/
│   ├── 01-docker-running.png
│   ├── 02-containers-up.png
│   ├── 03-kafka-ui-topic.png
│   ├── 04-producer.png
│   └── 05-consumer.png
└── notes/
    └── my-setup-notes.md
