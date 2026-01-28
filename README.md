# Real-Time Recommender System

Real-time recommendation engine using Spark Structured Streaming, Kafka (Redpanda), Airflow, and FastAPI.

## Tech Stack
- **Spark 4** (Streaming & Batch)
- **Airflow 3** (Orchestration)
- **Kafka / Redpanda** (Event Bus)
- **PostgreSQL** (Storage)
- **FastAPI** (Serving Layer)
- **Elastic & Kibana** (Real-time Dashboards)
- **Clickhouse** (OLAP)
- **Docker & Docker Compose**

## System Architecture

### Workflow
```text
[User Simulator]
      │
      └──(JSON Events)
              │
              ▼
     [Redpanda / Kafka]
              │
      ┌───────────────┬───────────────────────────────┐
      │               │                               │
      ▼               ▼                               ▼
(Kafka Connect)  [Spark Streaming]               (Kafka Connect)
  │               (Windowed Aggregation)              │
  │                        │                          │
  ▼                        ▼                          ▼
[Elasticsearch]       [PostgreSQL]              [ClickHouse]
      │                 (Hot Aggregates)         (Raw Events)
      ▼                        │                     │
   [Kibana]                    │                     │
                                │                     ▼
                                │          [Airflow DAGs for Aggregations]
                                │                 ├── Daily Aggregation
                                │                 ├── Weekly Aggregation
                                │                 ├── Monthly Aggregation
                                │                 └── Cleanup Old Data
                                │                     │
                                ▼                     ▼
                                
                              [PostgreSQL    |    Clickhouse ]
                                             │
                                             └──(Query)
                                                   │
                                                   ▼
                                                [FastAPI]
                                                   │
                                                   ▼
                                                [End User]
                     
[Airflow]
   ├── Trigger User Simulator
   ├── Health Checks
   ├── Daily/Weekly/Monthly Aggregations (from ClickHouse)
   └── Cleanup Hot Tables


==>> Realtime path      → Spark → PostgreSQL → FastAPI
==>> Batch path         → ClickHouse ← Airflow → PostgreSQL → FastAPI
==>> Observability      → Elasticsearch + Kibana (Realtime Dashboard)
```

### Components
1. **Real-Time Pipeline**:
   - **Ingestion**: `01-kafka-events.py` generates synthetic user interactions (views, clicks, purchases) and pushes them to the `user_interactions` Kafka topic.
   - **Processing**: `02-spark-streaming.py` consumes events from Kafka, performs windowed aggregations (10-min windows), calculates engagement scores, and upserts the results into PostgreSQL.

2. **Serving Layer (FastAPI)**:
   - Exposes a REST API to fetch the latest top-ranked recommendations.
   - Serves a real-time HTML dashboard.

3. **Orchestration (Airflow)**:
   - **Daily Aggregation**: Aggregates granular real-time data into daily summaries for long-term analytics_db.
   - **Maintenance**: Monitors stream health and cleans up old high-volume real-time data.

## Configuration
- Timezone: `Asia/Tehran` 

## Quick Start

1. **Start Infrastructure**
   ```bash
   docker compose -f compose-airflow.yml -f compose-redpanda.yml -f compose-spark.yaml -f compose-elastic.yml -f compose-clickhouse.yml up -d 
   ```

2. **Access Services**
   - **Airflow**: [http://localhost:8585](http://localhost:8585) (admin/admin)
   - **Spark Master**: [http://localhost:9080](http://localhost:9080)
   - **Redpanda Console**: [http://localhost:9100](http://localhost:9100)
   - **API Docs**: [http://localhost:8181/docs](http://localhost:8181/docs)

## Project Structure

```
RealTimeRecSys/
├── airflow/
│   ├── config/
│   │   └── airflow.cfg
│   ├── dags/
│   │   ├── daily_item_popularity.py
│   │   └── recommender_maintenance.py
│   └── logs/
├── api/
│   ├── routes/
│   │   └── recommendations.py
│   ├── static/
│   │   └── index.html
│   ├── database.py
│   ├── main.py
│   └── models.py
├── postgres/
│   └── init/
│       └── init-recommender.sql
├── spark/
│   ├── app/
│   │   ├── 01-kafka-events.py
│   │   └── 02-spark-streaming.py
│   ├── conf/
│   │   └── spark-defaults.conf
│   └── notebooks/
├── .env
├── compose-airflow.yml
├── compose-redpanda.yml
├── compose-spark.yaml
├── Dockerfile.airflow3-custom.final
├── Dockerfile.fastapi
├── Dockerfile.Spark4-Official.final
└── README.md
```
