-- ============================================================
-- Azure SQL setup for Agri Data Pipeline
-- Run this once in Azure SQL Query Editor or SSMS
-- Server : mntpdata.database.windows.net
-- DB     : free-sql-db-349968
-- ============================================================


-- ── 1. Create table (if not already done by pipeline auto-create) ──
IF NOT EXISTS (
    SELECT 1 FROM sys.objects
    WHERE object_id = OBJECT_ID(N'[dbo].[mandi_prices_backup_rename]')
      AND type = N'U'
)
BEGIN
    CREATE TABLE [dbo].[mandi_prices_backup_rename] (
        -- pipeline metadata
        [id]          BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        [loaded_at]   DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),

        -- data.gov.in agri arrival fields
        -- (auto-created by pipeline on first run; add extra cols here if needed)
        [State]            NVARCHAR(200),
        [District]         NVARCHAR(200),
        [Market]           NVARCHAR(200),
        [Commodity]        NVARCHAR(200),
        [Variety]          NVARCHAR(200),
        [Grade]            NVARCHAR(100),
        [Arrival_Date]     NVARCHAR(50),
        [Min_Price]        NVARCHAR(50),
        [Max_Price]        NVARCHAR(50),
        [Modal_Price]      NVARCHAR(50)
    );

    PRINT 'Table mandi_prices_backup_rename created.';
END
ELSE
BEGIN
    PRINT 'Table mandi_prices_backup_rename already exists.';
END
GO


-- ── 2. Helpful index on Arrival_Date for range queries ──────────────
IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'[dbo].[mandi_prices_backup_rename]')
      AND name = N'IX_mandi_ArrivalDate'
)
BEGIN
    CREATE NONCLUSTERED INDEX [IX_mandi_ArrivalDate]
        ON [dbo].[mandi_prices_backup_rename] ([Arrival_Date]);
    PRINT 'Index IX_mandi_ArrivalDate created.';
END
GO


-- ── 3. Quick sanity checks (run after a pipeline load) ──────────────

-- Row count
SELECT COUNT(*) AS total_rows
FROM [dbo].[mandi_prices_backup_rename];

-- Latest loaded batch
SELECT TOP 10 *
FROM [dbo].[mandi_prices_backup_rename]
ORDER BY loaded_at DESC;

-- Distinct dates present
SELECT DISTINCT Arrival_Date, COUNT(*) AS rows_for_date
FROM [dbo].[mandi_prices_backup_rename]
GROUP BY Arrival_Date
ORDER BY Arrival_Date DESC;
