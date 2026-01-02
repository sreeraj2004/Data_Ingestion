# Dynamic Data Pipeline with abctl

Modern data pipeline using **abctl** (latest Airbyte), Airflow, and MinIO.

## Quick Start

```bash
# 1. Setup (installs latest abctl)
./setup_pipeline.sh

# 2. Start all services
./start_pipeline.sh

# 3. Stop all services
./stop_pipeline.sh
```

## What's Included

- **Airbyte** (via abctl) - Latest version, auto-installed
- **Airflow** - DAG orchestration 
- **MinIO** - S3-compatible storage
- **PostgreSQL** - Airflow metadata

## Access Points

- **Airflow**: http://localhost:8080 (admin/admin)
- **Airbyte**: http://localhost:8000 (no auth)
- **MinIO**: http://localhost:9001 (minioadmin/minioadmin)

## How It Works

1. **abctl** installs the latest Airbyte automatically
2. DAG reads `pipeline-config.yaml` on every trigger
3. Creates missing sources/connections in Airbyte
4. Syncs data to MinIO in Parquet format

## Supported Sources

From your config:
- MySQL (mysql_sales)
- PostgreSQL (postgres_analytics) 
- MongoDB (mongodb_events)
- Kafka (kafka_events)
- CSV, JSON, REST API

## Benefits of abctl

- ✅ Always latest Airbyte version
- ✅ Simplified installation
- ✅ Better resource management
- ✅ Official Airbyte deployment method