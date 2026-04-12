"""
Agri Data Cloud Pipeline
------------------------
Fetches agricultural arrival data from data.gov.in API
for a rolling window (yesterday by default, or a custom date range),
converts to TSV, and appends into Azure SQL.

Environment variables required (set as GitHub Actions secrets):
  DATA_GOV_API_KEY   - data.gov.in API key
  AZURE_SQL_SERVER   - e.g. mntpdata.database.windows.net
  AZURE_SQL_DATABASE - e.g. free-sql-db-349968
  AZURE_SQL_USER     - SQL login username
  AZURE_SQL_PASSWORD - SQL login password

Optional overrides:
  START_DATE  - dd/mm/yyyy  (defaults to yesterday)
  END_DATE    - dd/mm/yyyy  (defaults to yesterday)
  TABLE_NAME  - target table (defaults to mandi_prices_backup_rename)
"""

import os
import sys
import io
import time
import logging
import requests
import pandas as pd
import pyodbc
from datetime import datetime, timedelta

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

SEP = "=" * 70

# ---------------------------------------------------------------------------
# Config — all values come from environment / GitHub secrets
# ---------------------------------------------------------------------------
API_KEY       = os.environ["DATA_GOV_API_KEY"]
RESOURCE_ID   = "35985678-0d79-46b4-9ed6-6f13308a1d24"
BASE_URL      = f"https://api.data.gov.in/resource/{RESOURCE_ID}"
DATE_FIELD    = "Arrival_Date"
DATE_FMT      = "%d/%m/%Y"

SQL_SERVER    = os.environ["AZURE_SQL_SERVER"]
SQL_DATABASE  = os.environ["AZURE_SQL_DATABASE"]
SQL_USER      = os.environ["AZURE_SQL_USER"]
SQL_PASSWORD  = os.environ["AZURE_SQL_PASSWORD"]
TABLE_NAME    = os.environ.get("TABLE_NAME", "mandi_prices_backup_rename")

LIMIT              = 2000
MAX_RETRIES        = 5
SLEEP_BETWEEN_REQS = 0.5      # seconds between paginated requests
SLEEP_BETWEEN_DAYS = 1.0      # seconds between date iterations
BATCH_INSERT_SIZE  = 500      # rows per INSERT batch to Azure SQL


# ---------------------------------------------------------------------------
# Date range resolution
# ---------------------------------------------------------------------------
def resolve_dates() -> tuple[str, str]:
    yesterday = (datetime.utcnow() - timedelta(days=1)).strftime(DATE_FMT)
    start = os.environ.get("START_DATE", yesterday).strip()
    end   = os.environ.get("END_DATE",   yesterday).strip()
    return start, end


# ---------------------------------------------------------------------------
# API fetch — single day, all pages
# ---------------------------------------------------------------------------
def fetch_day(session: requests.Session, date_str: str) -> pd.DataFrame:
    frames = []
    offset = 0

    while True:
        params = {
            "api-key": API_KEY,
            "format":  "json",
            "limit":   LIMIT,
            "offset":  offset,
            f"filters[{DATE_FIELD}]": date_str,
        }

        for attempt in range(1, MAX_RETRIES + 1):
            try:
                resp = session.get(BASE_URL, params=params, timeout=(10, 120))

                if resp.status_code == 429:
                    wait = 15 * attempt
                    log.warning("Rate-limited. Sleeping %ds (attempt %d/%d)", wait, attempt, MAX_RETRIES)
                    time.sleep(wait)
                    continue

                resp.raise_for_status()
                records = resp.json().get("records", [])

                if not records:
                    log.info("  offset=%-6d  records=0  (end of data)", offset)
                    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

                chunk = pd.DataFrame(records)
                chunk.columns = chunk.columns.str.strip()
                frames.append(chunk)
                log.info("  offset=%-6d  records=%d", offset, len(records))

                if len(records) < LIMIT:
                    return pd.concat(frames, ignore_index=True)

                offset += LIMIT
                time.sleep(SLEEP_BETWEEN_REQS)
                break  # success — exit retry loop

            except requests.exceptions.ReadTimeout:
                wait = 8 * attempt
                log.warning("  Timeout attempt %d/%d, retry in %ds", attempt, MAX_RETRIES, wait)
                time.sleep(wait)

            except requests.exceptions.HTTPError as exc:
                log.error("  HTTP error: %s", exc)
                raise

            except Exception as exc:
                wait = 8 * attempt
                log.warning("  Error: %s | retry %d/%d in %ds", exc, attempt, MAX_RETRIES, wait)
                time.sleep(wait)
        else:
            raise RuntimeError(f"Exhausted retries fetching {date_str} at offset {offset}")

    # unreachable — loop exits via return inside while
    return pd.DataFrame()


# ---------------------------------------------------------------------------
# Azure SQL helpers
# ---------------------------------------------------------------------------
def get_connection() -> pyodbc.Connection:
    driver = "{ODBC Driver 18 for SQL Server}"
    conn_str = (
        f"DRIVER={driver};"
        f"SERVER={SQL_SERVER},1433;"
        f"DATABASE={SQL_DATABASE};"
        f"UID={SQL_USER};"
        f"PWD={SQL_PASSWORD};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=30;"
    )
    return pyodbc.connect(conn_str, autocommit=False)


def ensure_table(conn: pyodbc.Connection, df: pd.DataFrame) -> None:
    """Create table if it does not exist, inferring columns from the DataFrame."""
    cols_sql = ",\n    ".join(
        f"[{col}] NVARCHAR(500)" for col in df.columns
    )
    ddl = f"""
IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[dbo].[{TABLE_NAME}]')
      AND type = N'U'
)
BEGIN
    CREATE TABLE [dbo].[{TABLE_NAME}] (
        [id]          BIGINT IDENTITY(1,1) PRIMARY KEY,
        [loaded_at]   DATETIME2 DEFAULT SYSUTCDATETIME(),
        {cols_sql}
    );
END
"""
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()
    log.info("Table [%s] verified / created.", TABLE_NAME)


def insert_rows(conn: pyodbc.Connection, df: pd.DataFrame) -> int:
    if df.empty:
        return 0

    cols      = list(df.columns)
    col_list  = ", ".join(f"[{c}]" for c in cols)
    placeholders = ", ".join("?" * len(cols))
    sql       = f"INSERT INTO [dbo].[{TABLE_NAME}] ({col_list}) VALUES ({placeholders})"

    # Replace NaN with None so pyodbc sends NULL
    df = df.where(pd.notnull(df), None)

    total = 0
    with conn.cursor() as cur:
        for start in range(0, len(df), BATCH_INSERT_SIZE):
            batch = df.iloc[start : start + BATCH_INSERT_SIZE]
            rows  = [tuple(r) for r in batch.itertuples(index=False, name=None)]
            cur.executemany(sql, rows)
            conn.commit()
            total += len(rows)
            log.info("  Inserted batch: %d rows (total so far: %d)", len(rows), total)

    return total


# ---------------------------------------------------------------------------
# TSV helper — written to stdout / artifact for inspection
# ---------------------------------------------------------------------------
def df_to_tsv(df: pd.DataFrame) -> str:
    buf = io.StringIO()
    df.to_csv(buf, sep="\t", index=False)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------
def main() -> None:
    start_str, end_str = resolve_dates()
    start_dt = datetime.strptime(start_str, DATE_FMT)
    end_dt   = datetime.strptime(end_str,   DATE_FMT)

    log.info(SEP)
    log.info("AGRI DATA CLOUD PIPELINE")
    log.info(SEP)
    log.info("Resource : %s", RESOURCE_ID)
    log.info("Table    : %s", TABLE_NAME)
    log.info("Range    : %s → %s", start_str, end_str)
    log.info(SEP)

    session = requests.Session()
    session.headers.update({
        "Accept-Encoding": "gzip, deflate",
        "User-Agent": "agri-pipeline/1.0",
    })

    all_frames: list[pd.DataFrame] = []
    current_dt = start_dt

    # ---------- fetch loop ----------
    while current_dt <= end_dt:
        date_str = current_dt.strftime(DATE_FMT)
        log.info("Fetching %s ...", date_str)

        try:
            df_day = fetch_day(session, date_str)
        except Exception as exc:
            log.error("Fatal error on %s: %s", date_str, exc)
            sys.exit(1)

        if df_day.empty:
            log.info("  No records for %s", date_str)
        else:
            log.info("  %d records fetched for %s", len(df_day), date_str)
            all_frames.append(df_day)

        current_dt += timedelta(days=1)
        if current_dt <= end_dt:
            time.sleep(SLEEP_BETWEEN_DAYS)

    if not all_frames:
        log.warning("No data fetched for the entire range. Exiting.")
        sys.exit(0)

    full_df = pd.concat(all_frames, ignore_index=True)
    full_df = full_df.drop_duplicates()
    log.info(SEP)
    log.info("Total rows (deduplicated): %d", len(full_df))

    # ---------- TSV output (saved as GitHub Actions artifact) ----------
    tsv_path = f"agri_data_{start_str.replace('/', '')}_{end_str.replace('/', '')}.tsv"
    full_df.to_csv(tsv_path, sep="\t", index=False)
    log.info("TSV written: %s  (%d rows)", tsv_path, len(full_df))

    # ---------- Azure SQL load ----------
    log.info("Connecting to Azure SQL: %s / %s", SQL_SERVER, SQL_DATABASE)
    try:
        conn = get_connection()
    except Exception as exc:
        log.error("DB connection failed: %s", exc)
        sys.exit(1)

    try:
        ensure_table(conn, full_df)
        inserted = insert_rows(conn, full_df)
        log.info(SEP)
        log.info("SUCCESS — %d rows inserted into [%s]", inserted, TABLE_NAME)
        log.info(SEP)
    except Exception as exc:
        log.error("DB load failed: %s", exc)
        conn.rollback()
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
