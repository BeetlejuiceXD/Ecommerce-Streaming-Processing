# Ecommerce Streaming Processing

A self-contained ecommerce event pipeline and dashboard. FastAPI sends customer actions to Kafka; Spark Structured Streaming validates and enriches them; Spark JDBC persists results in PostgreSQL; React displays the stored analytics. The interface separates simulated **Demo** data from **Real** pipeline data.

## Overview

This project demonstrates event ingestion, five-minute window aggregation, transactional JDBC consolidation, replay-safe processing, and a live analytics interface. The API acknowledges an event when Kafka accepts it. The dashboard marks it processed only when its ID appears in PostgreSQL. A separate database, topic, and checkpoint volume isolate this demo from the earlier course environment.

## Video walkthrough

> Video coming soon. Add a walkthrough link showing Real mode, event ingestion, and persisted dashboard metrics.

## Install and run

Requirements: Docker Desktop with Compose v2, 8 GB memory recommended, free host ports 15173 and 18000, and internet access for the initial build and Spark connector download.

```bash
git clone https://github.com/BeetlejuiceXD/Ecommerce-Streaming-Processing.git
cd Ecommerce-Streaming-Processing
cp .env.example .env
# Replace both placeholder passwords in .env with distinct private values.
docker compose -f compose.yaml -f compose.spark.yaml up -d --build
docker compose -f compose.yaml -f compose.spark.yaml ps
```

Open the dashboard at http://127.0.0.1:15173 and switch to **Real**. The API documentation is at http://127.0.0.1:18000/docs. Spark may take several minutes on first startup while it downloads connector JARs; its Ivy cache persists in a dedicated volume.

Send five sample events and inspect persisted results:

```bash
docker compose -f compose.yaml -f compose.spark.yaml exec -T spark \
  python3 /app/producer.py --records 5 --interval 0
curl -fsS http://127.0.0.1:18000/api/v1/metrics
curl -fsS http://127.0.0.1:18000/api/v1/consistency
```

The topic is created automatically. PostgreSQL initializes its schema when its dedicated volume is empty. Restarts retain data, checkpoints, and downloaded connectors. Stop the stack with `docker compose -f compose.yaml -f compose.spark.yaml down`. Avoid `--volumes` unless you intentionally want to erase this demo's data. Compose uses project name `ecommerce-streaming-portfolio` and does not join the course network.

## Architecture

```text
React (Demo / Real) ── POST ──> FastAPI ──> Kafka topic
         │                                   │
         │                                   ▼
         │                            Spark Structured Streaming
         │                                   │ Spark JDBC microbatches
         │                                   ▼
         └── GET <──── FastAPI <──── PostgreSQL events + 5-minute windows
```

`consumer.py` runs two streaming queries: validated events and five-minute category windows with a ten-minute watermark. `jdbc_sink.py` writes each microbatch through Spark JDBC into staging tables, then uses PostgreSQL transactions to merge rows and record batch digests. Event IDs and the batch ledger make retries safe. API GET routes read PostgreSQL; Kafka receipts alone never count as processed.

Main components: `consumer.py`, `jdbc_sink.py`, `backend/app/`, `frontend/src/`, and `database/`.

## Technical requirements

The pinned stack uses Spark 4.1.3, the matching Kafka SQL connector, PostgreSQL JDBC 42.7.14, PostgreSQL 18.6, Python 3.12 for FastAPI, React 19, and Vite 8. Spark runs as a non-root user; `spark-init` prepares writable checkpoint and Ivy volumes. Kafka becomes healthy before `kafka-init` creates the topic. Host ports bind to loopback.

To run the regular unit tests and frontend build locally:

```bash
cd frontend && npm ci && npm test && npm run build && cd ..
python3.12 -m venv .venv
.venv/bin/pip install -r backend/requirements-dev.txt
.venv/bin/pytest -q backend/tests tests/test_jdbc_sink.py
```

Additional isolated migration and recovery fixtures live under `tests/`. They are not part of normal startup. `.env`, virtual environments, caches, and generated assets are excluded from Git. Never commit real credentials.
