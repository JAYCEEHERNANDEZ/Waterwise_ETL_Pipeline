# WaterWise Airflow on Docker — setup guide

Runs one DAG, `waterwise_daily_etl` (`pipeline/dag_waterwise_daily_etl.py`),
daily at **01:00 Asia/Manila**. It has three tasks that run in order, and a
task starts only after the one before it succeeds:

```
extract  >>  transform  >>  load
```

| Task | Runs | Retried (3 times, 5 minutes apart) | Fails at once, no retry |
| --- | --- | --- | --- |
| `extract` | `pipeline.extract --full` (main WaterWise DB → `rawdata/`) | any failure | — |
| `transform` | `pipeline.transform` (`rawdata/` → `transformed/`) | read error, or no staged batch yet | REJECTED, MANUAL REVIEW |
| `load` | `pipeline.load` (`transformed/` → warehouse, `loaded/`) | no handover yet, or warehouse unreachable | REJECTED, MANUAL REVIEW |

Each task has a 30-minute time limit, and only one run of the DAG can be active
at a time.

## Prereqs

- Docker Desktop running (`docker run hello-world` works).
- `pipeline/.env` holds `WATERWISE_DB_URL` (pooler `:6543`, password
  URL-encoded: `?`->`%3F` `@`->`%40`). Never commit this file.
- For the load, `pipeline/.env` also holds `WAREHOUSE_DB_URL`: the
  session pooler URL (`:5432`) of the warehouse Supabase project, with
  the `etl_loader` role. Only `pipeline/.env` is passed to the containers,
  so a value in the repo-root `.env` is not seen by Airflow.
- The warehouse tables exist: run `db/warehouse_schema.sql` once in the
  warehouse project's SQL Editor. An existing warehouse also needs
  `db/warehouse_meter_incident_migration.sql` once.

## First-time init (run once, in this folder)

```powershell
docker compose up -d postgres
docker compose run --rm airflow-scheduler airflow db migrate
docker compose run --rm airflow-scheduler airflow users create `
  --username admin --password admin `
  --firstname Admin --lastname User --role Admin `
  --email admin@example.com
docker compose up -d
```

Then open **http://localhost:8080**, log in as `admin` / `admin`
(change the password in the UI), and unpause `waterwise_daily_etl`.

> First start downloads ~1 GB of images and pip-installs
> `psycopg2-binary pandas python-dotenv` in the containers —
> allow several minutes.

### Moving from the old three DAGs

Earlier versions had `waterwise_daily_extraction`,
`waterwise_daily_transformation` and `waterwise_daily_load`. Their files
are gone, but Airflow keeps their names and run history. To remove them
from the UI, delete each one (**trash icon** in the DAG list), or run:

```powershell
docker compose exec airflow-scheduler airflow dags delete waterwise_daily_extraction -y
docker compose exec airflow-scheduler airflow dags delete waterwise_daily_transformation -y
docker compose exec airflow-scheduler airflow dags delete waterwise_daily_load -y
```

## Daily use

- **Grid** view of `waterwise_daily_etl` shows one row per day with a
  green/red box for each task; click a box for its log.
- **Trigger DAG** (▶) runs the whole pipeline now.
- To rerun from a failed step, click its task and **Clear** it with
  **Downstream** selected: that task and the ones after it run again.
  Every stage is idempotent, so repeating a run is safe.
- Outputs land on your machine (mounted into the containers):
  `./rawdata/`, `./transformed/`, `./loaded/` (CSV copy of what the load
  published), `./quarantine/` and `./logs/`.

### When a task is red

- **`extract`**: check the task log, usually the database connection.
  `transform` and `load` do not run.
- **`transform` REJECTED or MANUAL REVIEW**: the batch is not handed to
  the load, so `load` shows *upstream_failed* and nothing is written to the
  warehouse. See `logs/waterwise-transformation/` and
  `quarantine/transformation/`; fix the cause, then clear `transform` with
  Downstream.
- **`load`**: the batch was not published; nothing was written. The task
  log, `warehouse.load_log` and `logs/waterwise-load/` name the failed
  check; rejected rows are in `quarantine/load/<run_date>/rejected.csv`.
- A load held for **MANUAL REVIEW** is published after review with:

  ```powershell
  docker compose exec -w /opt/airflow/dags airflow-scheduler `
    python -m pipeline.load --accept-warnings "<your name>"
  ```

  Add `--dry-run` to any load command to run every check and roll back.

## Useful commands

```powershell
docker compose ps            # status
docker compose logs -f airflow-scheduler   # scheduler logs
docker compose down          # stop everything
docker compose down -v       # stop + wipe metadata DB (runs history)
```

## Notes

- Timezone is `Asia/Manila`, so cron `0 1 * * *` = 01:00 Manila.
- Airflow here is the **scheduler/monitor**; each stage's logic stays in
  its own module and also runs standalone, outside Docker:
  `python -m pipeline.extract --dry-run`,
  `python -m pipeline.transform --dry-run`,
  `python -m pipeline.load --dry-run`.
- The DAG's `extract` task always runs a **full** extraction (`--full`),
  not the incremental window.
- The dashboard is not part of Airflow; it runs on its own with
  `python -m streamlit run dashboard/app.py` and reads the warehouse.
