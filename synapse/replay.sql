-- Optional streaming analytics view after replay completes.
USE RetailLens;
GO
CREATE OR ALTER VIEW dbo.replay_daily AS
SELECT * FROM OPENROWSET(BULK 'https://retaillens233807lake.dfs.core.windows.net/lake/gold/parquet/replay_daily/*.parquet', FORMAT='PARQUET') AS r;
GO
SELECT * FROM dbo.replay_daily ORDER BY day;
