# WaterWise Management System

WaterWise is a centralized management system for the Sucol water system. It manages consumer records, water meter readings, consumption records, billing information, payments, and account balances, with analytics and decision-support for water operations.

## Requirements

- Docker Desktop for the scheduled Airflow pipeline.
- Python 3.10+ and the dependencies in `pipeline/requirements.txt` for local runs.
- Source and warehouse database connection strings, stored only in ignored `.env` files.

## Run the scheduled pipeline

The project uses one Airflow DAG, `waterwise_daily_etl`, scheduled daily at
01:00 Asia/Manila. It runs `extract` → `transform` → `load` in sequence.

1. Configure the database URLs in `pipeline/.env`; see [DOCKER.md](DOCKER.md).
2. Add the required, unique Airflow secrets from [.env.example](.env.example)
   to the project-root `.env`. Keep any existing database URLs and never commit
   either `.env` file.
3. Create the warehouse schema by running `db/warehouse_schema.sql` in the
   warehouse project's SQL Editor.
4. Follow [DOCKER.md](DOCKER.md) to initialize Airflow, create an admin user,
   and trigger or monitor the DAG.

## Run the load stage locally

After an approved transformation handover exists and `WAREHOUSE_DB_URL` is
configured, install the pipeline dependencies and run:

```powershell
python -m pip install -r pipeline/requirements.txt
python -m pipeline.load --dry-run
```

The dry run performs validation and rolls back instead of publishing. To
publish an approved batch, run `python -m pipeline.load`. For held batches and
other options, see [docs/load.md](docs/load.md).

## Run tests

```powershell
python -m unittest discover -s tests -v
```

## Documentation

- [ETL Stage 1: Data Extraction](docs/extraction.md)
- [ETL Stage 2: Data Transformation](docs/transformation.md)
- [ETL Stage 3: Data Load](docs/load.md)
