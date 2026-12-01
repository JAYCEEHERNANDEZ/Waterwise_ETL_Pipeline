# WaterWise Airflow on Docker — setup guide

Runs one combined DAG. Its tasks execute in order as part of the same run:

| DAG | File | Schedule (Asia/Manila) | Task order |
| --- | --- | --- | --- |
| `waterwise_daily_etl` | `pipeline/dag_waterwise_daily_etl.py` | daily 01:00 | `extract` → `transform` → `load` |

The DAG runs extraction in full mode, then transforms that handover and loads
the approved output. It configures up to 3 retries, 5 minutes apart. Rejected
or manual-review outcomes from transformation or load are terminal and stop
downstream tasks; retryable task errors are retried.

## Prereqs

- Docker Desktop running (`docker run hello-world` works).
- Set unique `AIRFLOW_DB_PASSWORD`, `AIRFLOW_FERNET_KEY`, and
  `AIRFLOW_WEBSERVER_SECRET_KEY` values in the project-root `.env`, using
  [.env.example](.env.example) to generate them. Do not replace existing
  database URL settings in `.env`; Compose uses this file for its own
  configuration.
- If `postgres-db-volume` already exists from an earlier setup, migrate its
  PostgreSQL password and Airflow Fernet key before switching to new values.
  Compose does not change the password inside an existing database volume,
  and changing the Fernet key directly can make stored Airflow connections or
  variables unreadable. Do not delete the volume to work around this; it holds
  Airflow metadata and run history.
- `pipeline/.env` holds `WATERWISE_DB_URL` (pooler `:6543`, password
  URL-encoded: `?`->`%3F` `@`->`%40`). Never commit this file.
- For the load, `pipeline/.env` also holds `WAREHOUSE_DB_URL`: the
  session pooler URL (`:5432`) of the warehouse Supabase project, with
  the `etl_loader` role. `pipeline/.env` is loaded into the Airflow
  containers; the project-root `.env` is used only to interpolate the
  Compose settings listed above. A database URL stored only in the root
  `.env` is not passed to the pipeline.
- The warehouse tables exist: run `db/warehouse_schema.sql` once in the
  warehouse project's SQL Editor.

## First-time init (run once, in this folder)

```powershell
docker compose up -d postgres
docker compose run --rm airflow-scheduler airflow db migrate
$adminPassword = Read-Host -Prompt "Choose an Airflow admin password" -AsSecureString
$adminPasswordPlain = [System.Net.NetworkCredential]::new("", $adminPassword).Password
docker compose run --rm airflow-scheduler airflow users create `
  --username waterwise-admin --password $adminPasswordPlain `
  --firstname WaterWise --lastname Admin --role Admin `
  --email you@example.com
$adminPasswordPlain = $null
Remove-Variable adminPassword
docker compose up -d
```

Then open **http://localhost:8080**, log in with the username and password you
created, and unpause `waterwise_daily_etl`.

> First start downloads ~1 GB of images and pip-installs
> `psycopg2-binary pandas python-dotenv` in the containers —
> allow several minutes.

## Daily use

- The UI shows the three tasks and their logs for each run. Use **Trigger DAG**
  to run the complete pipeline manually, or **Clear/Retry** to retry a failed
  task/run.
- Outputs land in `./rawdata/`, `./transformed/`, `./quarantine/` and
  `./logs/` on your machine (mounted into the containers).
- A red `load` task means the batch was not published; the load transaction
  was rolled back. The task log, `warehouse.load_log` and
  `logs/waterwise-load/` name the failed check; rejected rows are in
  `quarantine/load/<run_date>/rejected.csv`.
- To publish a batch held by load-stage warnings, review the checks and run:

  ```powershell
  docker compose exec -w /opt/airflow/dags airflow-scheduler `
    python -m pipeline.load --run-date 2026-03-10 --accept-warnings "<your name>"
  ```

  If the transformation handover itself is on **MANUAL REVIEW**, release it
  with `--handover-released-by "<your name>"` instead:

  ```powershell
  docker compose exec -w /opt/airflow/dags airflow-scheduler `
    python -m pipeline.load --run-date 2026-03-10 --handover-released-by "<your name>"
  ```

  Replace the example date with the batch date. If load-stage warnings also
  need approval, pass both reviewer options. Add `--dry-run` to a load command
  to run the checks and load, then roll back without publishing.

## Useful commands

```powershell
docker compose ps            # status
docker compose logs -f airflow-scheduler   # scheduler logs
docker compose down          # stop everything
docker compose down -v       # stop + wipe metadata DB (runs history)
```

## Notes

- Timezone is `Asia/Manila`, so cron `0 1 * * *` = 01:00 Manila.
- Airflow orchestrates all three stages in one DAG. The stage code can also
  run independently: `python -m pipeline.extract --dry-run`,
  `python -m pipeline.transform --dry-run`, and
  `python -m pipeline.load --dry-run`.
- Tasks run sequentially; if extraction or transformation fails, downstream
  tasks do not run. Fix the cause, then retry the failed task or trigger the
  DAG again. The load stage rejects a batch that already completed
  successfully unless `--force-reload` is explicitly used.
