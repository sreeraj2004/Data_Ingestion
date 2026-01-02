# 🎯 Complete Project Overview: Airbyte Data Ingestion Pipeline

## What This Project Does

This is a **production-ready, configuration-driven ETL (Extract-Transform-Load) platform** that automatically syncs data from multiple sources into a data lake. Think of it as an automated pipeline that:

1. **Extracts** data from various databases (MySQL, PostgreSQL, MongoDB, Kafka, CSV, JSON, REST APIs)
2. **Loads** that data into MinIO (S3-compatible object storage) in Parquet format
3. **Tracks** schema changes automatically
4. **Orchestrates** everything using Apache Airflow
5. **Manages** metadata and execution history

---

## 🏗️ High-Level Architecture

```
                    Pipeline Configuration (YAML)
                              ↓
    ┌─────────────────────────────────────────────────┐
    │           Apache Airflow (Orchestration)        │
    │     ✓ Dynamically creates tasks per source      │
    │     ✓ Manages DAG execution and scheduling      │
    │     ✓ Handles retries and error handling        │
    └────────────────┬────────────────────────────────┘
                     ↓
    ┌─────────────────────────────────────────────────┐
    │            Airbyte (Data Integration)            │
    │     ✓ Creates/manages sources & destinations    │
    │     ✓ Handles connector logic for each source   │
    │     ✓ Manages incremental & full syncs          │
    └────────────────┬────────────────────────────────┘
                     ↓
    ┌─────────────────────────────────────────────────┐
    │              Data Sources Layer                  │
    │  ┌──────────────┬──────────────┬──────────────┐ │
    │  │    MySQL     │ PostgreSQL   │   MongoDB    │ │
    │  └──────────────┴──────────────┴──────────────┘ │
    │  ┌──────────────┬──────────────┬──────────────┐ │
    │  │    Kafka     │     CSV      │     JSON     │ │
    │  └──────────────┴──────────────┴──────────────┘ │
    │  ┌──────────────────────────────────────────┐   │
    │  │        REST API Endpoints                │   │
    │  └──────────────────────────────────────────┘   │
    └────────────────┬────────────────────────────────┘
                     ↓
    ┌─────────────────────────────────────────────────┐
    │        MinIO (Object Storage / Data Lake)       │
    │   Stores data as Parquet files with metadata   │
    │   Organized: bronze/{source}/{date}/{table}     │
    └─────────────────────────────────────────────────┘
                     ↓
    ┌─────────────────────────────────────────────────┐
    │        Metadata Store (PostgreSQL)              │
    │  ✓ Tracks execution history                     │
    │  ✓ Records schema versions                      │
    │  ✓ Monitors data lineage                        │
    └─────────────────────────────────────────────────┘
```

---

## 📁 Project Directory Structure

```
ingestion_workflow/
│
├── config/
│   └── pipeline_config.yml          # ⭐ MAIN CONFIGURATION FILE
│                                     # All sources, destinations, and settings
│
├── engine/                          # Core Python modules
│   ├── __init__.py
│   ├── airbyte_client.py           # ✓ Airbyte API integration
│   │   └── Manages sources, destinations, connections
│   ├── bronze_writer.py            # ✓ MinIO writer
│   │   └── Writes Parquet files to object storage
│   ├── config_loader.py            # ✓ YAML config parser
│   │   └── Environment variable substitution
│   ├── schema_evolution.py         # ✓ Schema change detection
│   │   └── Handles new/removed/changed columns
│   ├── metadata_store.py           # ✓ Execution tracking
│   │   └── Stores history in PostgreSQL
│   ├── retry_handler.py            # ✓ Error handling
│   │   └── Exponential backoff retry logic
│   ├── validators.py               # ✓ Config validation
│   ├── logger.py                   # ✓ Structured logging
│   │   └── Trace IDs for request tracking
│   └── __pycache__/
│
├── airflow/                         # Apache Airflow DAGs
│   ├── dags/
│   │   ├── dynamic_pipeline_dag.py # ⭐ MAIN ORCHESTRATION DAG
│   │   │   └── Creates tasks dynamically from config
│   │   └── __pycache__/
│   └── logs/                        # Airflow execution logs
│
├── docker/                          # Docker Compose configs
│   ├── docker-compose.yml           # Root network/volume definitions
│   ├── docker-compose.datasources.yml  # MySQL, PostgreSQL, MongoDB
│   ├── docker-compose.metadata.yml  # PostgreSQL metadata store
│   ├── airbyte/
│   │   ├── docker-compose.airbyte.yml
│   │   ├── development.yml
│   │   ├── flags.yml
│   │   └── configs/
│   ├── airflow/                     # Airflow containers
│   ├── minio/                       # MinIO object storage
│   ├── temporal/                    # Temporal workflow engine
│   ├── engine/                      # Engine container
│   ├── config/                      # Configuration files
│   └── sample_data/                 # Test data
│
├── tests/
│   ├── test_pipeline.py
│   └── __pycache__/
│
├── sample_data/
│   ├── api/
│   ├── csv/
│   ├── json/
│   ├── mongodb/
│   ├── mysql/
│   └── postgres/
│
├── requirements.txt                 # Python dependencies
├── setup.py                        # Setup and validation script
├── README.md                        # Quick start guide
├── EXECUTIVE_SUMMARY.md            # Audit findings
└── _ARCHIVE/                        # Old documentation
```

---

## 🔑 Key Components Explained

### 1. **Configuration System** (`pipeline_config.yml`)
- **Everything is configuration-driven** - no hardcoding
- **Sources**: Define which databases to sync from
- **Destinations**: Where to write data (MinIO)
- **Retry policy**: How many times to retry on failure
- **Schema evolution**: Rules for handling schema changes
- **Monitoring**: Alert settings

**Example:**
```yaml
sources:
  - name: mysql_sales
    type: mysql
    load_mode: incremental
    config:
      host: ${MYSQL_HOST}  # Environment variable
      database: ${MYSQL_DATABASE}
      tables:
        - name: orders
          incremental_column: updated_at  # For incremental sync
```

### 2. **Airbyte Integration** (`airbyte_client.py`)
- Manages **source connectors** (how to connect to databases)
- Manages **destination connectors** (where to write data)
- Creates **connections** that tie sources to destinations
- Monitors **sync jobs** and their status
- Supports 6+ source types natively

### 3. **Dynamic DAG** (`dynamic_pipeline_dag.py`)
- **Reads the config** and creates Airflow tasks dynamically
- Creates one task per source
- Each task:
  1. Validates configuration
  2. Creates Airbyte connection
  3. Triggers sync job
  4. Monitors completion
  5. Writes metadata
  6. Handles schema evolution

### 4. **Bronze Layer Writer** (`bronze_writer.py`)
- Writes data to MinIO as **Parquet files**
- Organizes data: `bronze/{source_type}/{date}/{table}.parquet`
- Supports **partitioning** (daily/monthly/yearly)
- Handles **compression** (Snappy)
- Validates **schema** before writing

### 5. **Schema Evolution** (`schema_evolution.py`)
- **Detects schema changes** automatically
- Handles:
  - **New columns**: Add as nullable
  - **Removed columns**: Keep as null
  - **Type changes**: Cast to string
- **Tracks history** of all schema versions
- Generates **schema diff reports**

### 6. **Metadata Store** (`metadata_store.py`)
- Stores execution history in PostgreSQL
- Tracks:
  - Which tables were synced
  - When they were synced
  - How many rows
  - Schema changes
  - Errors

### 7. **Logging System** (`logger.py`)
- **Structured logging** with trace IDs
- Correlates all logs for a single sync
- JSON format for easy parsing
- Supports DEBUG, INFO, WARNING, ERROR levels

---

## 🚀 How It Works: End-to-End Flow

### Step 1: Configuration Time
```
User edits pipeline_config.yml with:
├── Database credentials (env variables)
├── Table names to sync
├── Sync frequency (cron)
├── Load mode (incremental/full)
└── Schema evolution rules
```

### Step 2: DAG Trigger (Manual or Scheduled)
```
Airflow DAG starts → Reads config.yml
```

### Step 3: Task Execution (Per Source)
```
For each enabled source:
  1. validate_config_task
     ├─ Check YAML syntax
     ├─ Validate directories exist
     ├─ Check credentials are set
     └─ Verify endpoints are reachable
  
  2. create_airbyte_connection_task
     ├─ Create source connector
     ├─ Create destination connector
     ├─ Link them in a connection
     └─ Handle retries with exponential backoff
  
  3. trigger_sync_task
     ├─ Start Airbyte sync job
     ├─ Poll for completion
     ├─ Handle timeout
     └─ Check for errors
  
  4. write_bronze_layer_task
     ├─ Get synced data
     ├─ Validate schema
     ├─ Convert to Parquet
     ├─ Write to MinIO
     └─ Create partitions
  
  5. schema_evolution_task
     ├─ Compare current vs new schema
     ├─ Detect changes
     ├─ Apply evolution rules
     ├─ Log differences
     └─ Update metadata
  
  6. write_metadata_task
     ├─ Record sync execution
     ├─ Store row counts
     ├─ Log data lineage
     └─ Update metadata database
```

### Step 4: Data At Rest
```
MinIO (Data Lake):
  bronze/
    ├── mysql_sales/
    │   └── 2025-01-01/
    │       ├── orders.parquet
    │       ├── customers.parquet
    │       └── products.parquet
    ├── postgres_analytics/
    │   └── 2025-01-01/
    │       ├── employees.parquet
    │       └── departments.parquet
    └── mongodb_events/
        └── 2025-01-01/
            ├── user_events.parquet
            └── system_logs.parquet
```

---

## 💾 Supported Data Sources

| Source | Type | Load Mode | Status |
|--------|------|-----------|--------|
| **MySQL** | Relational | Incremental/Full | ✅ Enabled |
| **PostgreSQL** | Relational | Incremental/Full | ✅ Enabled |
| **MongoDB** | NoSQL | Incremental/Full | ✅ Enabled |
| **Kafka** | Streaming | Incremental | ✅ Enabled |
| **CSV** | Files | Full | ❌ Disabled (example) |
| **JSON** | Files | Full | ❌ Disabled (example) |
| **REST API** | API | Incremental | ❌ Disabled (example) |

---

## 🐳 Docker Services

The project runs 6-7 containerized services:

1. **Airbyte** (Port 8000)
   - Web UI for managing connectors
   - API for automation
   - Runs sync jobs

2. **Apache Airflow** (Port 8080)
   - DAG scheduler
   - Task orchestrator
   - Web UI for monitoring

3. **PostgreSQL** (Multiple instances)
   - Airbyte database
   - Airflow database
   - Metadata database for pipeline

4. **MinIO** (Port 9001)
   - S3-compatible object storage
   - Bronze layer data lake
   - Parquet files

5. **MySQL** (Test source)
   - Sample data source
   - Test data for development

6. **MongoDB** (Test source)
   - NoSQL test source
   - Test collections

7. **Temporal** (Background job processor)
   - Runs Airbyte workflows

---

## 🔧 Key Features

### ✅ Configuration-Driven
- **Zero hardcoding** - all config in YAML
- Environment variable substitution
- Support for `${VAR}` and `${VAR:default}` syntax

### ✅ Incremental Syncing
- Tracks last sync cursor
- Only fetches new/changed data
- Reduces load on source databases

### ✅ Automatic Schema Evolution
- Detects new columns automatically
- Handles removed columns gracefully
- Tracks type changes
- Maintains schema history

### ✅ Retry & Error Handling
- **Exponential backoff** (10s → 20s → 40s → ...)
- Configurable max retries
- Connection timeout handling
- Detailed error logging

### ✅ Metadata Tracking
- Execution history (when, how long, status)
- Row counts per sync
- Schema version tracking
- Data lineage

### ✅ Structured Logging
- Trace IDs for request correlation
- JSON format for parsing
- Configurable log levels
- Log to file or stdout

### ✅ Idempotent Operations
- Safe to re-run without duplicates
- Overwrites old Parquet files
- Handles connection recreation

---

## 🛠️ How to Build from Scratch

### Phase 1: Understand the Foundation
1. **Learn Apache Airflow basics**
   - DAGs and task dependencies
   - XCom (cross-task communication)
   - Dynamic task generation

2. **Learn Airbyte basics**
   - Source/Destination/Connection model
   - Sync jobs and monitoring
   - API endpoints

3. **Learn object storage concepts**
   - S3-compatible storage
   - MinIO as S3 alternative
   - Parquet file format

### Phase 2: Set Up Infrastructure
1. **Docker Compose setup**
   - Create docker-compose.yml files
   - Define networks and volumes
   - Start all services

2. **Initialize databases**
   - PostgreSQL for metadata/Airflow
   - MySQL/MongoDB for test data
   - Schema creation

3. **Configure Airbyte**
   - Set workspace ID
   - Create source definitions
   - Create destination definitions

### Phase 3: Build Core Modules (In Order)

1. **Config Loader** (easiest)
   - YAML parsing
   - Environment variable substitution
   - Validation

2. **Logger** (foundation)
   - Structured logging
   - Trace ID propagation
   - Log formatting

3. **Validators** (simple)
   - Config validation rules
   - Path checking
   - Type validation

4. **Retry Handler** (important)
   - Exponential backoff logic
   - Timeout handling
   - Error classification

5. **Airbyte Client** (complex)
   - HTTP API wrapper
   - Source/destination management
   - Job monitoring
   - Error handling

6. **Bronze Writer** (important)
   - MinIO client initialization
   - Parquet file writing
   - Partitioning logic
   - Schema validation

7. **Metadata Store** (medium)
   - PostgreSQL connection
   - Table schema
   - CRUD operations

8. **Schema Evolution** (complex)
   - Schema comparison
   - Change detection
   - History tracking
   - Rule application

### Phase 4: Build Orchestration

1. **Simple DAG**
   - Single source sync
   - Basic error handling
   - Manual execution

2. **Dynamic DAG**
   - Loop through sources
   - Dynamic task creation
   - Task dependencies

3. **Add Monitoring**
   - Success/failure alerts
   - Metadata recording
   - Schema change tracking

### Phase 5: Testing & Deployment

1. **Unit tests**
   - Test each module independently
   - Mock external services

2. **Integration tests**
   - Test full pipeline
   - Use test databases

3. **Deploy to production**
   - Configure credentials
   - Set resource limits
   - Enable monitoring

---

## 📊 Configuration Example

```yaml
pipeline:
  name: dynamic_ingestion_pipeline
  run_mode: manual
  timezone: UTC

sources:
  - name: mysql_sales
    enabled: true
    type: mysql
    load_mode: incremental
    sync_frequency: "0 */6 * * *"  # Every 6 hours
    priority: high
    config:
      host: ${MYSQL_HOST}
      port: ${MYSQL_PORT:3306}
      database: ${MYSQL_DATABASE}
      tables:
        - name: orders
          incremental_column: updated_at
          primary_key: order_id

destinations:
  - name: minio_bronze
    type: s3
    enabled: true
    config:
      s3_endpoint: ${MINIO_ENDPOINT:http://minio:9000}
      s3_bucket_name: bronze
      format_type: parquet
```

---

## 🎓 Skills You'd Learn Building This

✅ **Data Engineering**
- ETL pipeline design
- Incremental processing
- Schema evolution

✅ **Orchestration**
- Airflow DAGs
- Task dependencies
- Error handling

✅ **Integration**
- Multiple data sources
- API integration
- Connector development

✅ **Cloud/Storage**
- Object storage (S3, MinIO)
- Parquet format
- Data partitioning

✅ **DevOps**
- Docker/Docker Compose
- Multi-service orchestration
- Environment management

✅ **Database**
- Multiple source types
- Incremental sync logic
- Metadata tracking

✅ **Software Design**
- Configuration-driven architecture
- Retry patterns
- Error handling
- Logging systems

---

## 🚀 Next Steps to Build

1. Start with Docker Compose setup
2. Build config_loader module first
3. Create simple Airbyte client
4. Build MinIO writer
5. Create basic Airflow DAG
6. Add schema evolution
7. Add monitoring & alerting
8. Add tests

---

## 📞 Key Metrics This Tracks

- **Execution Time**: How long each sync takes
- **Row Counts**: How many records per table
- **Schema Changes**: What columns were added/removed
- **Error Rates**: How many syncs fail
- **Data Lineage**: Where each file came from
- **Sync Frequency**: How often data is updated

This is a **production-grade data pipeline** that could handle real enterprise ETL workloads!