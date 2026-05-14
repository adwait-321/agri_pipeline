"""
Agri Data Cloud Pipeline
------------------------
Fetches agricultural arrival data from data.gov.in API
for today (by default, or a custom date range),
converts to TSV, and appends into Azure SQL.

Environment variables required (set as GitHub Actions secrets):
  DATA_GOV_API_KEY   - data.gov.in API key
  AZURE_SQL_SERVER   - e.g. mntpdata.database.windows.net
  AZURE_SQL_DATABASE - e.g. free-sql-db-349968
  AZURE_SQL_USER     - SQL login username
  AZURE_SQL_PASSWORD - SQL login password

Optional overrides:
  START_DATE  - dd/mm/yyyy  (defaults to today)
  END_DATE    - dd/mm/yyyy  (defaults to today)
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
RESOURCE_ID   = "9ef84268-d588-465a-a308-a864a43d0070"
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
SLEEP_BETWEEN_REQS = 0.5
SLEEP_BETWEEN_DAYS = 1.0
BATCH_INSERT_SIZE  = 2000

# ---------------------------------------------------------------------------
# Schema — must match actual Azure SQL column types in mandi_prices_backup_rename
# ---------------------------------------------------------------------------
#   state           varchar(100)
#   district        varchar(100)
#   market          varchar(100)
#   commodity       varchar(150)
#   variety         varchar(100)
#   grade           varchar(100)
#   arrival_date    datetime
#   min_price       decimal(10,2)
#   max_price       decimal(10,2)
#   modal_price     decimal(10,2)
#   commodity_code  varchar(50)     -- will always be NULL (removed from new API)

DECIMAL_COLS = ["min_price", "max_price", "modal_price"]
DATE_COLS    = ["arrival_date"]

# Sentinel bad values that should become NULL
BAD_VALUES = {"", "N/A", "n/a", "-", "NULL", "null", "None", "none", "nan", "NaN", "NA"}


# ---------------------------------------------------------------------------
# Date range resolution
# API only serves today's data, so default to today (UTC).
# Override via START_DATE / END_DATE env vars for backfills.
# ---------------------------------------------------------------------------
def resolve_dates() -> tuple[str, str]:
    today = datetime.utcnow().strftime(DATE_FMT)
    start = os.environ.get("START_DATE", today).strip()
    end   = os.environ.get("END_DATE",   today).strip()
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
                break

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

    return pd.DataFrame()


# ---------------------------------------------------------------------------
# Schema normalisation
# ---------------------------------------------------------------------------
def normalise_df(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    df.columns = df.columns.str.strip().str.lower()
    log.info("Columns after normalisation: %s", df.columns.tolist())

    str_cols = [c for c in df.columns if c not in DECIMAL_COLS + DATE_COLS]
    for col in str_cols:
        if col in df.columns:
            df[col] = df[col].astype(str).str.strip().replace(BAD_VALUES, None)

    for col in DECIMAL_COLS:
        if col not in df.columns:
            log.warning("Expected decimal column '%s' not found in DataFrame.", col)
            continue

        original_non_null = df[col].notna().sum()

        df[col] = (
            df[col]
            .astype(str)
            .str.replace(",", "", regex=False)
            .str.strip()
            .replace(BAD_VALUES, None)
        )
        df[col] = pd.to_numeric(df[col], errors="coerce")

        coerced_to_null = original_non_null - df[col].notna().sum()
        if coerced_to_null > 0:
            log.warning("  Column '%s': %d value(s) could not be parsed as decimal → NULL",
                        col, coerced_to_null)

    for col in DATE_COLS:
        if col not in df.columns:
            log.warning("Expected date column '%s' not found in DataFrame.", col)
            continue

        parsed = pd.to_datetime(df[col], dayfirst=True, errors="coerce")
        bad_dates = parsed.isna() & df[col].notna()
        if bad_dates.sum() > 0:
            log.warning("  Column '%s': %d value(s) could not be parsed as datetime → NULL",
                        col, bad_dates.sum())
            log.warning("  Sample bad values: %s", df.loc[bad_dates, col].unique()[:10].tolist())

        df[col] = parsed.dt.strftime("%Y-%m-%d %H:%M:%S")
        df[col] = df[col].where(parsed.notna(), other=None)

    log.info("Schema normalisation complete.")
    log.info("  Decimal cols : %s", [c for c in DECIMAL_COLS if c in df.columns])
    log.info("  Date cols    : %s", [c for c in DATE_COLS    if c in df.columns])
    log.info("  NaN counts   :\n%s", df[DECIMAL_COLS + DATE_COLS].isna().sum().to_string())

    return df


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
    conn = pyodbc.connect(conn_str, autocommit=False)
    return conn


def ensure_table(conn: pyodbc.Connection) -> None:
    ddl = f"""
IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[dbo].[{TABLE_NAME}]')
      AND type = N'U'
)
BEGIN
    CREATE TABLE [dbo].[{TABLE_NAME}] (
        [id]             BIGINT IDENTITY(1,1) PRIMARY KEY,
        [loaded_at]      DATETIME2 DEFAULT SYSUTCDATETIME(),
        [state]          NVARCHAR(100)   NULL,
        [district]       NVARCHAR(100)   NULL,
        [market]         NVARCHAR(100)   NULL,
        [commodity]      NVARCHAR(150)   NULL,
        [variety]        NVARCHAR(100)   NULL,
        [grade]          NVARCHAR(100)   NULL,
        [arrival_date]   DATETIME        NULL,
        [min_price]      DECIMAL(10,2)   NULL,
        [max_price]      DECIMAL(10,2)   NULL,
        [modal_price]    DECIMAL(10,2)   NULL,
        [commodity_code] NVARCHAR(50)    NULL
    );
END
"""
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()
    log.info("Table [%s] verified / created.", TABLE_NAME)


def delete_existing_dates(conn: pyodbc.Connection, start_dt: datetime, end_dt: datetime) -> None:
    """
    Delete all rows in the table whose arrival_date falls within [start_dt, end_dt].
    This prevents duplicates when the pipeline is re-run for the same date(s).
    """
    sql = f"""
        DELETE FROM [dbo].[{TABLE_NAME}]
        WHERE CAST(arrival_date AS DATE) BETWEEN ? AND ?
    """
    start_sql = start_dt.strftime("%Y-%m-%d")
    end_sql   = end_dt.strftime("%Y-%m-%d")

    with conn.cursor() as cur:
        cur.execute(sql, start_sql, end_sql)
        deleted = cur.rowcount
    conn.commit()
    log.info("Pre-insert cleanup: deleted %d existing row(s) for %s → %s",
             deleted, start_sql, end_sql)


def insert_rows(conn: pyodbc.Connection, df: pd.DataFrame) -> int:
    if df.empty:
        return 0

    cols         = list(df.columns)
    col_list     = ", ".join(f"[{c}]" for c in cols)
    placeholders = ", ".join("?" * len(cols))
    sql          = f"INSERT INTO [dbo].[{TABLE_NAME}] ({col_list}) VALUES ({placeholders})"

    total = 0
    with conn.cursor() as cur:
        cur.fast_executemany = True
        for start in range(0, len(df), BATCH_INSERT_SIZE):
            batch = df.iloc[start : start + BATCH_INSERT_SIZE]

            rows = []
            for r in batch.itertuples(index=False, name=None):
                row = tuple(
                    None if (v is None or (isinstance(v, float) and pd.isna(v)))
                    else v
                    for v in r
                )
                rows.append(row)

            cur.executemany(sql, rows)
            conn.commit()
            total += len(rows)
            log.info("  Inserted batch: %d rows (total so far: %d)", len(rows), total)

    return total


# ---------------------------------------------------------------------------
# TSV helper
# ---------------------------------------------------------------------------
def df_to_tsv(df: pd.DataFrame, path: str) -> None:
    df.to_csv(path, sep="\t", index=False)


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

    # Combine and deduplicate
    full_df = pd.concat(all_frames, ignore_index=True)
    full_df = full_df.drop_duplicates()
    log.info(SEP)
    log.info("Total rows (deduplicated): %d", len(full_df))

    # Write raw TSV (before type coercion, for audit trail)
    tsv_path = f"agri_data_{start_str.replace('/', '')}_{end_str.replace('/', '')}.tsv"
    df_to_tsv(full_df, tsv_path)
    log.info("TSV written: %s  (%d rows)", tsv_path, len(full_df))

    # Normalise types to match Azure SQL schema
    full_df = normalise_df(full_df)

    # Connect and load
    log.info("Connecting to Azure SQL: %s / %s", SQL_SERVER, SQL_DATABASE)
    try:
        conn = get_connection()
    except Exception as exc:
        log.error("DB connection failed: %s", exc)
        sys.exit(1)

    try:
        ensure_table(conn)
        delete_existing_dates(conn, start_dt, end_dt)   # idempotent re-runs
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
