"""Read the WaterWise warehouse for the dashboard (read-only).

Connection: DASHBOARD_DB_URL (role warehouse_reader, SELECT only) from
pipeline/.env or .env. WAREHOUSE_DB_URL (role etl_loader) is used as a
fallback until the reader role has a password. The session is opened
read-only either way, so the dashboard can never change warehouse data.

The data is small (a few thousand rows), so each table is read once into
pandas and every filter and aggregation happens in memory.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import psycopg2
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / "pipeline" / ".env")
load_dotenv(ROOT / ".env")

QUERIES = {
    "consumers": """
        SELECT dc.consumer_key, dc.consumer_id, dc.full_name, dc.active_flag,
               dp.purok_label
        FROM warehouse.dim_consumer dc
        JOIN warehouse.dim_purok dp ON dp.purok_key = dc.purok_key
    """,
    "consumption": """
        SELECT fc.consumer_key, fc.reading_year, fc.reading_month,
               fc.consumption_cbm::float8 AS consumption_cbm, dp.purok_label
        FROM warehouse.fact_consumption fc
        JOIN warehouse.dim_consumer dc ON dc.consumer_key = fc.consumer_key
        JOIN warehouse.dim_purok dp ON dp.purok_key = dc.purok_key
    """,
    "billing": """
        SELECT fb.billing_key, fb.consumer_key, fb.billing_year, fb.billing_month,
               fb.due_date, fb.total_bill::float8 AS total_bill,
               fb.remaining_balance::float8 AS remaining_balance, fb.status,
               fb.days_overdue, fb.overdue_bucket, fb.is_flagged_account,
               dc.consumer_id, dc.full_name, dp.purok_label
        FROM warehouse.fact_billing fb
        JOIN warehouse.dim_consumer dc ON dc.consumer_key = fb.consumer_key
        JOIN warehouse.dim_purok dp ON dp.purok_key = dc.purok_key
    """,
    "payments": """
        SELECT fp.payment_key, fp.payment_year, fp.payment_month, fp.payment_method,
               fp.total_paid::float8 AS total_paid, dp.purok_label
        FROM warehouse.fact_payment fp
        JOIN warehouse.fact_billing fb ON fb.billing_key = fp.billing_key
        JOIN warehouse.dim_consumer dc ON dc.consumer_key = fb.consumer_key
        JOIN warehouse.dim_purok dp ON dp.purok_key = dc.purok_key
    """,
    "freshness": """
        SELECT max(load_end_ts) AS loaded_at, max(batch_id) AS batch_id
        FROM warehouse.latest_successful_load
    """,
}


@dataclass
class WarehouseData:
    consumers: pd.DataFrame
    consumption: pd.DataFrame
    billing: pd.DataFrame
    payments: pd.DataFrame
    loaded_at: pd.Timestamp | None
    batch_id: str | None


def get_dsn() -> str:
    dsn = os.environ.get("DASHBOARD_DB_URL") or os.environ.get("WAREHOUSE_DB_URL")
    if not dsn:
        raise RuntimeError(
            "Set DASHBOARD_DB_URL (role warehouse_reader) in pipeline/.env or .env")
    return dsn


def _frame(cur, sql: str) -> pd.DataFrame:
    cur.execute(sql)
    return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


def load_warehouse() -> WarehouseData:
    conn = psycopg2.connect(get_dsn(), connect_timeout=10)
    try:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            frames = {name: _frame(cur, sql) for name, sql in QUERIES.items()}
    finally:
        conn.close()

    fresh = frames.pop("freshness")
    loaded_at = fresh.at[0, "loaded_at"] if len(fresh) else None
    batch_id = fresh.at[0, "batch_id"] if len(fresh) else None
    billing = frames["billing"]
    billing["due_date"] = pd.to_datetime(billing["due_date"])
    return WarehouseData(
        consumers=frames["consumers"],
        consumption=frames["consumption"],
        billing=billing,
        payments=frames["payments"],
        loaded_at=pd.Timestamp(loaded_at).tz_convert("Asia/Manila") if loaded_at else None,
        batch_id=batch_id,
    )
