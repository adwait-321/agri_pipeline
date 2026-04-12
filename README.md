# Agri Data Cloud Pipeline

Fully automated pipeline: **data.gov.in API → TSV → Azure SQL**,
scheduled daily via GitHub Actions with zero local machine involvement.

---

## Architecture

```
data.gov.in API
      │  (HTTPS / JSON)
      ▼
GitHub Actions runner (Ubuntu)
      │  scripts/pipeline.py
      │  • paginated fetch by date
      │  • deduplication
      │  • writes TSV artifact
      │  • batch INSERT via pyodbc
      ▼
Azure SQL (mntpdata.database.windows.net)
      └─ free-sql-db-349968
           └─ dbo.mandi_prices_backup_rename
```

**Schedule:** daily at **02:30 UTC (08:00 IST)**, fetching the previous day's data.
**Manual trigger:** available from the GitHub Actions UI with an optional custom date range.

---

## Repository structure

```
.
├── .github/
│   └── workflows/
│       └── agri_pipeline.yml   ← GitHub Actions workflow
├── scripts/
│   └── pipeline.py             ← main fetch + load script
├── sql/
│   └── setup_table.sql         ← one-time Azure SQL setup
├── requirements.txt
└── README.md
```

---

## One-time setup

### Step 1 — Fork / create the GitHub repository

Push all files in this folder to a new GitHub repository (public or private).

### Step 2 — Add GitHub Actions secrets

Go to your repo → **Settings → Secrets and variables → Actions → New repository secret**
and add all five secrets below:

| Secret name          | Value                                      |
|----------------------|--------------------------------------------|
| `DATA_GOV_API_KEY`   | `579b464db66ec23bdd0000012bcb0318b10c4f3576fe8af31602aa37` |
| `AZURE_SQL_SERVER`   | `mntpdata.database.windows.net`            |
| `AZURE_SQL_DATABASE` | `free-sql-db-349968`                       |
| `AZURE_SQL_USER`     | *(your SQL login username)*                |
| `AZURE_SQL_PASSWORD` | *(your SQL login password)*                |

Optional — only needed if you want to override the default table:

| Secret name  | Value                           |
|--------------|---------------------------------|
| `TABLE_NAME` | `mandi_prices_backup_rename`    |

### Step 3 — Allow outbound connections in Azure SQL firewall

In Azure portal → **SQL server → Networking → Firewall rules**:
- Enable **"Allow Azure services and resources to access this server"**
- GitHub Actions runners use dynamic IPs, so this toggle is the simplest solution.

### Step 4 — Run the SQL setup script (optional)

The pipeline auto-creates the table on first run. If you prefer to create it
yourself with a precise schema and index:

```sql
-- Run sql/setup_table.sql in Azure portal Query Editor or SSMS
```

### Step 5 — Test with a manual run

1. Go to **Actions → Agri Data Pipeline → Run workflow**
2. Enter a specific `start_date` and `end_date` (e.g. `01/04/2026` → `02/04/2026`)
3. Watch the logs — look for `SUCCESS — N rows inserted`
4. Check the TSV in the **Artifacts** section of the completed run

---

## How the pipeline works

### Fetch logic (`scripts/pipeline.py`)

1. Resolves date range from env vars (`START_DATE`, `END_DATE`).
   - Scheduled runs default to **yesterday**.
   - Manual runs use the dates entered in the UI.
2. Opens a `requests.Session` and iterates day by day.
3. For each day, paginates through the API (2,000 records/page) until exhausted.
4. Handles **rate limits** (HTTP 429) and **timeouts** with exponential back-off.
5. Concatenates all pages, deduplicates, writes a `.tsv` file.
6. Connects to Azure SQL via **pyodbc + ODBC Driver 18**.
7. Auto-creates the table if missing (all columns as `NVARCHAR(500)`).
8. Inserts rows in batches of 500 using `executemany`.

### Retry strategy

| Condition      | Behaviour                          |
|----------------|------------------------------------|
| HTTP 429       | sleep 15 × attempt seconds         |
| Read timeout   | sleep 8 × attempt seconds          |
| Any other error| sleep 8 × attempt seconds          |
| 5 failures     | pipeline exits with error code 1   |

---

## Manual backfill

To load a historical range, trigger the workflow manually:

```
start_date: 17/09/2025
end_date:   01/02/2026
```

GitHub Actions has a **6-hour job limit**. For very large ranges (many months),
split into ~30-day chunks and trigger separately.

---

## Environment variable reference

| Variable           | Source          | Default           | Description                    |
|--------------------|-----------------|-------------------|--------------------------------|
| `DATA_GOV_API_KEY` | Secret          | —                 | data.gov.in API key            |
| `AZURE_SQL_SERVER` | Secret          | —                 | Azure SQL server hostname      |
| `AZURE_SQL_DATABASE`| Secret         | —                 | Database name                  |
| `AZURE_SQL_USER`   | Secret          | —                 | SQL login username             |
| `AZURE_SQL_PASSWORD`| Secret         | —                 | SQL login password             |
| `TABLE_NAME`       | Secret/Input    | `mandi_prices_backup_rename` | Target table      |
| `START_DATE`       | Workflow input  | Yesterday (UTC)   | Range start (dd/mm/yyyy)       |
| `END_DATE`         | Workflow input  | Yesterday (UTC)   | Range end (dd/mm/yyyy)         |

---

## Monitoring

- **GitHub Actions** tab shows every run, its logs, and status (✅ / ❌).
- Failed runs generate an `::error::` annotation visible in the summary.
- The TSV artifact is retained for **30 days** per run for inspection.
- Azure SQL: run the sanity-check queries in `sql/setup_table.sql` any time.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---------|-------------|-----|
| `pyodbc.OperationalError: login failed` | Wrong SQL credentials | Re-check `AZURE_SQL_USER` / `AZURE_SQL_PASSWORD` secrets |
| `Cannot open server … firewall` | Azure firewall blocking GitHub IPs | Enable *Allow Azure services* in Azure SQL Networking |
| HTTP 403 from API | Expired or wrong API key | Update `DATA_GOV_API_KEY` secret |
| 0 rows fetched | No data for that date | Normal for public holidays — check the API manually |
| Job times out (>120 min) | Very large date range | Split range into smaller chunks |
