-- Execute using the built-in serverless SQL endpoint.
IF DB_ID('RetailLens') IS NULL CREATE DATABASE RetailLens;
GO
USE RetailLens;
GO
CREATE OR ALTER VIEW dbo.monthly_sales AS
SELECT * FROM OPENROWSET(BULK 'https://retaillens233807lake.dfs.core.windows.net/lake/gold/parquet/monthly/*.parquet', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW dbo.products AS
SELECT * FROM OPENROWSET(BULK 'https://retaillens233807lake.dfs.core.windows.net/lake/gold/parquet/products/*.parquet', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW dbo.country_sales AS
SELECT * FROM OPENROWSET(BULK 'https://retaillens233807lake.dfs.core.windows.net/lake/gold/parquet/countries/*.parquet', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW dbo.retention_metrics AS
SELECT * FROM OPENROWSET(BULK 'https://retaillens233807lake.dfs.core.windows.net/lake/gold/parquet/retention_metrics/*.parquet', FORMAT='PARQUET') AS r;
GO
CREATE OR ALTER VIEW dbo.quality AS
SELECT * FROM OPENROWSET(BULK 'https://retaillens233807lake.dfs.core.windows.net/lake/gold/parquet/quality/*.parquet', FORMAT='PARQUET') AS r;
GO
SELECT TOP 10 * FROM dbo.products ORDER BY sales_gbp DESC;
SELECT * FROM dbo.monthly_sales ORDER BY month;
SELECT TOP 10 * FROM dbo.country_sales ORDER BY sales_gbp DESC;
SELECT * FROM dbo.retention_metrics;
SELECT * FROM dbo.quality;
