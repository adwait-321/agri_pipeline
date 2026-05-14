"""
Agri Data Cloud Pipeline
------------------------
Fetches agricultural arrival data from data.gov.in API
(always returns today's full dataset — date filtering not supported),
converts to TSV, and loads into Azure SQL.

Environment variables required (set as GitHub Actions secrets):
  DATA_GOV_API_KEY   - data.gov.in API key
  AZURE_SQL_SERVER   - e.g. mntpdata.database.windows.net
  AZURE_SQL_DATABASE - e.g. free-sql-db-349968
  AZURE_SQL_USER     - SQL login username
  AZURE_SQL_PASSWORD - SQL login password

Optional overrides:
  TABLE_NAME  - target table (defaults to mandi_prices_backup_rename)
"""

import os
import sys
import time
import logging
import requests
import pandas as pd
import pyodbc
from datetime import datetime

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
# Config
# ---------------------------------------------------------------------------
API_KEY       = os.environ["DATA_GOV_API_KEY"]
RESOURCE_ID   = "9ef84268-d588-465a-a308-a864a43d0070"
BASE_URL      = f"https://api.data.gov.in/resource/{RESOURCE_ID}"

SQL_SERVER    = os.environ["AZURE_SQL_SERVER"]
SQL_DATABASE  = os.environ["AZURE_SQL_DATABASE"]
SQL_USER      = os.environ["AZURE_SQL_USER"]
SQL_PASSWORD  = os.environ["AZURE_SQL_PASSWORD"]
TABLE_NAME    = os.environ.get("TABLE_NAME", "mandi_prices_backup_rename")

LIMIT              = 2000
MAX_RETRIES        = 5
SLEEP_BETWEEN_REQS = 0.5
BATCH_INSERT_SIZE  = 2000

# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------
DECIMAL_COLS = ["min_price", "max_price", "modal_price"]
DATE_COLS    = ["arrival_date"]
BAD_VALUES   = {"", "N/A", "n/a", "-", "NULL", "null", "None", "none", "nan", "NaN", "NA"}


# ---------------------------------------------------------------------------
# API fetch — all pages, no date filter (API does not support it)
# ---------------------------------------------------------------------------
def fetch_all(session: requests.Session) -> pd.DataFrame:
    frames = []
    offset = 0

    while True:
        params = {
            "api-key": API_KEY,
            "format":  "json",
            "limit":   LIMIT,
            "offset":  offset,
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
                payload = resp.json()
                records = payload.get("records", [])

                if not records:
                    log.info("  offset=%-6d  records=0  (end of data)", offset)
                    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

                chunk = pd.DataFrame(records)
                chunk.columns = chunk.columns.str.strip()
                frames.append(chunk)

                total = payload.get("total", "?")
                log.info("  offset=%-6d  records=%-5d  (total reported by API: %s)",
                         offset, len(records), total)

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
            raise RuntimeError(f"Exhausted retries at offset {offset}")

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
            log.warning("Expected decimal column '%s' not found.", col)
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
        coerced = original_non_null - df[col].notna().sum()
        if coerced > 0:
            log.warning("  Column '%s': %d value(s) could not be parsed as decimal → NULL", col, coerced)

    for col in DATE_COLS:
        if col not in df.columns:
            log.warning("Expected date column '%s' not found.", col)
            continue
        parsed = pd.to_datetime(df[col], dayfirst=True, errors="coerce")
        bad = parsed.isna() & df[col].notna()
        if bad.sum() > 0:
            log.warning("  Column '%s': %d bad date(s) → NULL", col, bad.sum())
            log.warning("  Sample: %s", df.loc[bad, col].unique()[:10].tolist())
        df[col] = parsed.dt.strftime("%Y-%m-%d %H:%M:%S")
        df[col] = df[col].where(parsed.notna(), other=None)

    log.info("Schema normalisation complete.")
    log.info("  NaN counts:\n%s", df[DECIMAL_COLS + DATE_COLS].isna().sum().to_string())
    return df


# ---------------------------------------------------------------------------
# Azure SQL helpers
# ---------------------------------------------------------------------------
def get_connection() -> pyodbc.Connection:
    conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={SQL_SERVER},1433;"
        f"DATABASE={SQL_DATABASE};"
        f"UID={SQL_USER};"
        f"PWD={SQL_PASSWORD};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
        "Connection Timeout=30;"
    )
    return pyodbc.connect(conn_str, autocommit=False)


def ensure_table(conn: pyodbc.Connection) -> None:
    ddl = f"""
IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[dbo].[{TABLE_NAME}]') AND type = N'U'
)
BEGIN
    CREATE TABLE [dbo].[{TABLE_NAME}] (
        [id]             BIGINT IDENTITY(1,1) PRIMARY KEY,
        [loaded_at]      DATETIME2 DEFAULT SYSUTCDATETIME(),
        [state]          NVARCHAR(100)  NULL,
        [district]       NVARCHAR(100)  NULL,
        [market]         NVARCHAR(100)  NULL,
        [commodity]      NVARCHAR(150)  NULL,
        [variety]        NVARCHAR(100)  NULL,
        [grade]          NVARCHAR(100)  NULL,
        [arrival_date]   DATETIME       NULL,
        [min_price]      DECIMAL(10,2)  NULL,
        [max_price]      DECIMAL(10,2)  NULL,
        [modal_price]    DECIMAL(10,2)  NULL,
        [commodity_code] NVARCHAR(50)   NULL
    );
END
"""
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()
    log.info("Table [%s] verified / created.", TABLE_NAME)


def delete_today(conn: pyodbc.Connection, date_str: str) -> None:
    """Delete existing rows for today before inserting — makes re-runs idempotent."""
    sql = f"DELETE FROM [dbo].[{TABLE_NAME}] WHERE CAST(arrival_date AS DATE) = ?"
    with conn.cursor() as cur:
        cur.execute(sql, date_str)
        deleted = cur.rowcount
    conn.commit()
    log.info("Pre-insert cleanup: deleted %d existing row(s) for %s", deleted, date_str)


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
            rows = [
                tuple(
                    None if (v is None or (isinstance(v, float) and pd.isna(v))) else v
                    for v in r
                )
                for r in batch.itertuples(index=False, name=None)
            ]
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
    today_str = datetime.utcnow().strftime("%Y-%m-%d")        # for SQL delete
    today_fmt = datetime.utcnow().strftime("%d/%m/%Y")        # for log / TSV name

    log.info(SEP)
    log.info("AGRI DATA CLOUD PIPELINE")
    log.info(SEP)
    log.info("Resource : %s", RESOURCE_ID)
    log.info("Table    : %s", TABLE_NAME)
    log.info("Date     : %s (today — API serves current day only)", today_fmt)
    log.info(SEP)

    session = requests.Session()
    session.headers.update({
        "Accept-Encoding": "gzip, deflate",
        "User-Agent": "agri-pipeline/1.0",
    })

    log.info("Fetching all pages ...")
    try:
        df = fetch_all(session)
    except Exception as exc:
        log.error("Fatal error during fetch: %s", exc)
        sys.exit(1)

    if df.empty:
        log.warning("No data returned by API. Exiting.")
        sys.exit(0)

    df = df.drop_duplicates()
    log.info(SEP)
    log.info("Total rows (deduplicated): %d", len(df))

    # Write raw TSV for audit trail
    tsv_path = f"agri_data_{today_fmt.replace('/', '')}.tsv"
    df_to_tsv(df, tsv_path)
    log.info("TSV written: %s  (%d rows)", tsv_path, len(df))

    # Normalise types
    df = normalise_df(df)

    # Connect and load
    log.info("Connecting to Azure SQL: %s / %s", SQL_SERVER, SQL_DATABASE)
    try:
        conn = get_connection()
    except Exception as exc:
        log.error("DB connection failed: %s", exc)
        sys.exit(1)

    try:
        ensure_table(conn)
        delete_today(conn, today_str)
        inserted = insert_rows(conn, df)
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
