# Olympic Medallion Data Pipeline

End-to-end data engineering project that loads Olympic athlete datasets into a local Docker stack, builds a **landing → bronze → silver → gold** lakehouse with Apache Airflow and Apache Spark, and runs a Spark Structured Streaming job from Kafka into Kafka and MySQL — with data-quality guards at each write boundary.

**Author:** Igor Kushneruk

## Architecture

Two complementary paths share the same MySQL source data (`athlete_bio`, `athlete_event_results`) and the same local Docker services.

### Batch medallion lake (Airflow)

Airflow DAG `kushneruk_fp_datalake` (unchanged id) runs three Spark jobs via `SparkSubmitOperator` on connection `spark_default` (`local[*]`):

1. **Landing → Bronze** (`landing_to_bronze.py`) — downloads `athlete_bio.csv` and `athlete_event_results.csv` from the public FTP mirror, validates headers/content, publishes an immutable `data/landing` with SHA-256 manifest, then writes Parquet under `bronze/{table}`.
2. **Bronze → Silver** (`bronze_to_silver.py`) — cleans string columns, deduplicates rows, writes Parquet under `silver/{table}`.
3. **Silver → Gold** (`silver_to_gold.py`) — joins bio and event results, aggregates average height/weight by sport, medal, sex, and country NOC into `gold/avg_stats`.

### Streaming path (Kafka + Spark)

1. `streaming/01_events_to_kafka.py` — reads `athlete_event_results` from MySQL and publishes JSON messages to Kafka topic `athlete_event_results`.
2. `streaming/02_streaming_pipeline.py` — Spark Structured Streaming joins live events with filtered `athlete_bio`, aggregates average height/weight, and sinks to topic `athlete_avg_stats` plus MySQL table `olympic_dataset.athlete_avg_stats`.
3. `streaming/03_print_topic.py` — samples messages from the output topic for a quick sanity check.

### Data-quality guards

Shared helpers in `guards.py` enforce CSV/HTML rejection, exact column contracts, non-empty datasets, immutable landing manifests (SHA-256), and atomic Parquet / MySQL table swaps so partial writes do not publish broken layers.

```mermaid
flowchart TB
  subgraph Source
    FTP["FTP CSV<br/>athlete_bio / athlete_event_results"]
    MySQL[("MySQL<br/>olympic_dataset")]
  end

  FTP -->|mysql-load| MySQL
  FTP -->|landing_to_bronze| Landing["data/landing<br/>+ manifest.json"]

  subgraph Batch["Airflow DAG kushneruk_fp_datalake"]
    Landing --> Bronze["bronze/*.parquet"]
    Bronze --> Silver["silver/*.parquet"]
    Silver --> Gold["gold/avg_stats"]
  end

  subgraph Stream["Spark Structured Streaming"]
    MySQL -->|01_events_to_kafka| KafkaIn["Kafka topic<br/>athlete_event_results"]
    MySQL -->|athlete_bio JDBC| StreamJob["02_streaming_pipeline"]
    KafkaIn --> StreamJob
    StreamJob --> KafkaOut["Kafka topic<br/>athlete_avg_stats"]
    StreamJob --> MySQLOut[("MySQL<br/>athlete_avg_stats")]
  end
```

## Tech stack

Versions taken from `Dockerfile` and `docker-compose.yml`:

| Component | Version / image |
| --- | --- |
| Apache Airflow | `2.10.4` (`apache/airflow:2.10.4-python3.11`) |
| Python | `3.11` |
| Apache Spark / PySpark | `3.5.1` |
| Java | OpenJDK 17 |
| Airflow Spark provider | `apache-airflow-providers-apache-spark==4.11.0` |
| kafka-python | `2.2.15` |
| MySQL | `8.4` (`mysql:8.4`) |
| MySQL Connector/J | `8.0.32` (`jars/mysql-connector-j-8.0.32.jar`) |
| Apache Kafka | `3.9.0` (`apache/kafka:3.9.0`, KRaft) |
| PostgreSQL (Airflow metadata) | `16` (`postgres:16`) |
| Spark ↔ Kafka package | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` |

## Quick start (Docker)

1. Copy environment defaults and generate Airflow secrets (see [Environment](#environment)):

   ```bash
   cp .env.example .env
   ```

2. Build and start the stack:

   ```bash
   docker compose up -d --build
   docker compose logs -f mysql-load
   ```

   Wait until `mysql-load` exits successfully. The first run builds the image and loads both CSVs into MySQL.

3. Open Airflow at [http://localhost:8080](http://localhost:8080) — username `airflow`, password `airflow` (created by `airflow-init`).

4. MySQL from the host: `localhost:3306` with credentials from `.env`. Inside the compose network the hosts are `mysql` and `kafka:9092` (host-published Kafka listener: `localhost:19092`).

5. Stop:

   ```bash
   docker compose down
   ```

### Environment

`.env.example` ships with **local demo** MySQL credentials (`olympic` / `olympic`) suitable only for this Docker stand. Airflow crypto keys must be generated locally — never commit real values:

```bash
# FERNET_KEY
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# AIRFLOW_WEBSERVER_SECRET_KEY (any long random string)
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

Put the outputs into `.env` as `FERNET_KEY` and `AIRFLOW_WEBSERVER_SECRET_KEY`.

## Run the batch DAG

After the stack is healthy, trigger DAG `kushneruk_fp_datalake` in the Airflow UI (or via the CLI inside the webserver/scheduler container). Tasks run in order:

`landing_to_bronze` → `bronze_to_silver` → `silver_to_gold`

Lake directories (`data/landing`, `bronze`, `silver`, `gold`) live under the project root and are mounted into Airflow/Spark containers at `/opt/project`.

## Run the streaming job

Use the `tools` Compose profile (`app` service):

```bash
docker compose --profile tools run --rm app streaming/01_events_to_kafka.py
docker compose --profile tools run --rm app streaming/02_streaming_pipeline.py
docker compose --profile tools run --rm app streaming/03_print_topic.py
```

- `01` writes event rows to topic `athlete_event_results` (skips if the topic already has messages).
- `02` computes average height/weight and writes to topic `athlete_avg_stats` and table `olympic_dataset.athlete_avg_stats`. Pass `--follow` for a continuous 15s trigger; the default uses `availableNow` and exits when the backlog is processed.
- `03` prints a sample of output-topic messages.

## Data source

CSV files are downloaded from the public GoIT FTP mirror used by this project:

`https://ftp.goit.study/neoversity/`

- Batch landing step: `athlete_bio.csv`, `athlete_event_results.csv`
- `mysql-load` service: same files into MySQL tables `athlete_bio` and `athlete_event_results`

## Project structure

```text
.
├── dags/kushneruk/          # Airflow DAG + Spark batch jobs
│   ├── project_solution.py  # DAG kushneruk_fp_datalake
│   ├── landing_to_bronze.py
│   ├── bronze_to_silver.py
│   └── silver_to_gold.py
├── streaming/               # Kafka producer, Structured Streaming, topic printer
├── mysql/load_olympic.py    # One-shot CSV → MySQL loader
├── guards.py                # Validation and atomic publish helpers
├── layout.py                # Paths, table names, column contracts
├── bootstrap_spark.py       # Local Spark session bootstrap
├── jars/                    # MySQL JDBC driver
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
└── .env.example
```

## Possible improvements

- Replace the single-node `local[*]` Spark connection with a dedicated cluster / Kubernetes executor for larger datasets.
- Add automated tests for `guards.py` contracts and streaming foreachBatch publish semantics.
- Persist lake layers to object storage (S3/GCS) instead of the local volume mount.
- Wire CI to build the Compose image and run a smoke path (mysql-load + one Spark job).
- Externalize Airflow UI credentials and rotate demo MySQL passwords outside `.env.example` defaults.
