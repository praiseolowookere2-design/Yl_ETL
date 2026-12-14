# YouTube ELT Pipeline

Extracts video data from a YouTube playlist via the YouTube API, saves it as dated JSON,
loads it into PostgreSQL staging and core schemas, and runs Soda data quality checks on
both. Orchestrated with Apache Airflow in Docker.

## Architecture
YouTube API → dated JSON → PostgreSQL (staging → core) → Soda checks on both schemas

Three chained Airflow DAGs, defined in `dags/main.py`:
1. `produce_dag` (daily at 15:00, Africa/Lagos): get playlist ID → get video IDs →
   get video data → save to JSON, then triggers `update_db`.
2. `update_db`: loads the data into the `staging` schema, then the `core` schema,
   then triggers `run_data_quality`.
3. `run_data_quality`: runs Soda scans on `staging`, then on `core`.

## Stack
Python, Apache Airflow 2.9, Docker Compose, PostgreSQL, Soda, pytest

## Setup
1. Clone the repo
2. Copy `.env.example` to `.env` and add your YouTube API key and database settings
   (never commit `.env`)
3. Run `docker compose up -d`
4. Open Airflow at http://localhost:8080 and trigger `produce_dag`.
   It triggers `update_db`, which triggers `run_data_quality`.

## Project structure
- `dags/main.py`: the three DAGs
- `api/projectwork.py`: YouTube extraction functions (playlist ID, video IDs,
  video data, save to JSON)
- `data_warehouse/dwh.py`: functions that load the staging and core tables
- `data_quality/soda.py`: runs Soda scans against a schema
- `tests/`: pytest fixtures that mock Airflow Variables and the Postgres connection
  (no real credentials needed), load all DAGs with `DagBag`, and open a real
  Postgres connection for integration tests
- `docker/postgres/`: Postgres container setup

## What I learned
- Chaining DAGs with `TriggerDagRunOperator` keeps each stage separate, so I can rerun
  the database load or the quality checks without calling the API again.
- Splitting `staging` from `core` keeps raw loaded data apart from cleaned data, and
  scanning both with Soda catches problems early.
- Settings like `catchup=False`, `max_active_runs=1` and execution timeouts stop runs
  from piling up or hanging.
- Mocking Airflow Variables and connections in tests means no real credentials are needed.
- Several of my runs failed because my machine is slow and tasks hit their timeout, so I
  increased the `execution_timeout`.