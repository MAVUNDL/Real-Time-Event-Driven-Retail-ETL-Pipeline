# Real-Time Event-Driven Retail ETL Pipeline

A high-throughput, real-time data engineering sandbox that simulates live transactional telemetry, streams it through an asynchronous event backbone, processes it via a defensive micro-batch transformation layer, and sinks it into a columnar OLAP database for real-time visualization.

This project extends the structural foundation of [Python-Synthetic-Data-Generator](https://github.com/MAVUNDL/Python-Syntetic-Data-Generator) by infusing Python generators (`yield`) directly into the pipeline execution loop, eliminating in-memory bottlenecks to enable constant, real-time streaming capabilities.

---

## 🏗️ Architecture Overview

The system follows a decoupled, event-driven architecture designed to model extreme production constraints like network latency, data anomalies, and runtime schema drift.

```
[ RealTimeDataSimulator ]
         │ (Generates & stream-serializes rows via Python Generator)
         ▼
    [ Apache Kafka ] ──► [ kafka-ui (Port 8085) ]
         │ (Topic: 'Synthetic_data' / Append-Only Commit Log)
         ▼
[ RealTimeETLPipeline ]
   ├── 1. KafkaExtractor (Asynchronous polling)
   ├── 2. DataTransformer (Defensive casting & calculated metrics)
   └── 3. ClickHouseLoader (Micro-batch buffer flushing via HTTP 8123)
         │
         ▼
 [ ClickHouse OLAP ] ──► [ Grafana Dashboard (Port 3000) ]

```

### Key Engineering Features:

* **Zero-Memory Streaming Footprint:** Replaced monolithic `pd.DataFrame` concatenation with an `itertuples()`-backed row generator yielding data line-by-line directly to network socket buffers.
* **Schema-Drift Resilience:** Incorporates a defensive data mutation filter using fallback parsers and a ClickHouse `Map(String, String)` structural layout to ingest untracked upstream columns on the fly without breaking downstream consumer loops.
* **OLAP-Optimized Micro-Batching:** Protects ClickHouse storage performance by aggregating incoming Kafka streams into explicit structural matrices flushed via configured chunk sizes or time-window limits.
* **Multi-Process Orchestration:** Uses OS-level parallel processing to operate the producer simulation and the ETL ingestion pipeline concurrently inside a single command scope.

---

## 🛠️ Tech Stack

* **Runtime Framework:** Python 3.11+
* **Data Manipulation:** Pandas, NumPy
* **Event Broker:** Apache Kafka (Confluent Platform 8.2.0 KRaft mode)
* **Storage Engine:** ClickHouse (Columnar OLAP Database)
* **Visualization:** Grafana, Provectus Labs Kafka-UI
* **Containerization:** Docker, Docker Compose

---

## 📦 System Configuration & Orchestration

The infrastructure is fully containerized inside a isolated internal network bridge (`kafka-net`).

### `docker-compose.yml`

```yaml
services:

  broker:
    image: confluentinc/cp-kafka:8.2.0
    container_name: broker
    hostname: broker
    ports:
      - "9092:9092"
      - "9101:9101"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@broker:29093"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_LISTENERS: "PLAINTEXT://broker:29092,CONTROLLER://broker:29093,PLAINTEXT_HOST://0.0.0.0:9092"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://broker:29092,PLAINTEXT_HOST://localhost:9092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_LOG_DIRS: "/tmp/kraft-combined-logs"
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
      KAFKA_JMX_PORT: 9101
      KAFKA_JMX_HOSTNAME: localhost
    networks:
      - kafka-net

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    ports:
      - "8085:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: broker:29092
    depends_on:
      - broker
    networks:
      - kafka-net

  # 1. Added ClickHouse Server
  clickhouse:
    image: clickhouse/clickhouse-server:latest
    container_name: clickhouse
    hostname: clickhouse
    ports:
      - "8123:8123" # HTTP interface (used by Python ClickHouse clients)
      - "9000:9000" # Native client port
    environment:
      - CLICKHOUSE_USER=admin          # Explicitly set username
      - CLICKHOUSE_PASSWORD=adminpassword  # Explicitly set password
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
    networks:
      - kafka-net

  # 2. Added Grafana
  grafana:
    image: grafana/grafana:latest
    container_name: grafana
    ports:
      - "3000:3000" # Grafana Web UI
    environment:
      - GF_SECURITY_ADMIN_PASSWORD=admin # Default login is admin/admin
    depends_on:
      - clickhouse
    networks:
      - kafka-net

networks:
  kafka-net:
```

---

## 💾 ClickHouse Schema Target Definition

To maintain extreme analytics execution speed while remaining loose enough to capture unexpected column renames or runtime additions from our schema drift simulation, the database uses a optimized `MergeTree` table engine with a catch-all dynamic mapping column:

```sql
CREATE TABLE IF NOT EXISTS default.synthetic_metrics (
    id String,
    date String,
    store_id Int32,
    customer_id Int32,
    product_id String,
    product_name String,
    quantity Int32,
    unit_price Float64,
    total_amount Float64,
    payment_method String,
    region String,
    processed_at DateTime64(3),
    
    -- Ingestion policy for drifted columns
    all_attributes Map(String, String)
) ENGINE = MergeTree()
ORDER BY (region, store_id, processed_at);

```

---

## 🚀 Deployment & Execution Guide

### 1. Provision Infrastructure

Bring up the Kafka cluster, databases, and monitoring interfaces using Docker:

```bash
docker compose up -d

```

Verify that containers are operational:

```bash
docker compose ps

```

### 2. Install Project Dependencies

Enforce isolated environment installations via `uv` or standard pip:

```bash
uv pip install pyyaml confluent-kafka clickhouse-connect pandas numpy

```

### 3. Run the Real-Time Streaming Platform

Execute the unified entrypoint script. This spins up the parallel consumer thread first, immediately followed by the streaming simulator loop:

```bash
python main.py

```

### 4. Monitor Ingestion Interactively

* **Kafka Message Visualization:** Open `http://localhost:8085` to monitor live topic payload streams.
* **Direct Database Verification:** Execute queries directly against the container to view micro-batch increments:
```bash
docker exec -it clickhouse clickhouse-client --user admin --password adminpassword --query "SELECT count(), avg(total_amount) FROM default.synthetic_metrics"

```


* **Grafana Visualization:** Open `http://localhost:3000` (`admin`/`admin`), connect your ClickHouse data source to server address `clickhouse:9000`, and start building live telemetry charts!
