# Implementation and architecture

## Verified cloud flow

The project ingested the full official UCI workbook, normalized both sheets, and uploaded the source and manifest to the ADLS Gen2 landing container. Azure Data Factory copied 117,503,834 bytes into lake/bronze/transactions.csv. Its copy-only pipeline RetailLensBatch succeeded. Azure Databricks then ran the two-task job RetailLens Azure — Batch and Streaming against the Bronze file, stored curated Delta tables, trained a logistic regression model, published Gold outputs, and replayed historical events through Spark Structured Streaming. The two tasks shared a four-core ephemeral job cluster that terminated after success.

![Architecture](architecture.png)

The proposed Synapse SQL serving layer remains pending because all regions allowed by the student subscription rejected provisioning. The published RetailLensEndToEnd pipeline performed the copy but its native Databricks Job activity failed (3200). The linked-service test returned 9512 and an explicit workspace ingress network policy error. The verified demonstration starts the ADF copy and Databricks job separately. The Plotly dashboard reads actual exported Gold Parquet tables.

## Evidence

![ADF Monitor, successful copy and unsuccessful combined pipeline](screenshots/adf-monitor.jpg)

![Databricks successful batch and streaming tasks with cluster terminated](screenshots/databricks-run.jpg)

![Dashboard with Gold analytics](screenshots/dashboard.jpg)

| Evidence | Location |
|---|---|
| Input SHA-256, source sheets, row count | evidence/manifest.json |
| Copy run, bytes, duration | evidence/adf_copy_run.json |
| Batch/stream job, model, replay | evidence/databricks_run.json |
| Gold tables | evidence/gold/parquet/ |
| Cloud provisioning and integration limits | evidence/provisioning_status.json |

## Key implementation snippets

### Ingestion and audit

```python
total = sum(sheets.values())
if total != 1_067_371:
    raise ValueError(f"Expected the complete UCI release, got {total:,} rows")
```

The source is retained in the landing container. The ADF Binary dataset references the normalized file and copies it into Bronze using managed identity authentication.

### Databricks cleaning and Delta Lake

```python
unique = clean.dropDuplicates().cache()
sales = unique.filter("status = 'sale'").drop("status")
sales = sales.withColumn("line_sales",
    (F.col("quantity") * F.col("unit_price")).cast("decimal(24,4)"))
sales.write.format("delta").mode("overwrite").save(f"{root}/silver/sales")
```

Missing IDs remain valid for sales analysis. The retention cohort uses only identified buyers. Positive merchandise sales exclude cancellations, invalid quantities/prices and non-merchandise codes.

### Time-aware retention model

```python
train = features.filter("cutoff < '2011-09-01'")
test = features.filter("cutoff = '2011-09-01'")
model = Pipeline(stages=[assembler, scaler,
    LogisticRegression(maxIter=35, regParam=0.05)]).fit(train)
```

The snippet summarizes the actual assembler and scaler setup in retail_pipeline.py. Features are computed from a 180-day history. The target indicates a purchase in the next 60 days. Training and test cutoffs are chronological. The Gold customer segments are descriptive rules (Frequent, Recent, Dormant).

### Bounded streaming replay

```python
events = spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(replay_path)
query = (events.writeStream.format("delta").outputMode("append")
    .option("checkpointLocation", f"{root}/stream/checkpoint-2011-11")
    .trigger(availableNow=True).start(f"{root}/stream/events-2011-11"))
query.awaitTermination()
```

The event stream is a replay of November 2011 history. Checkpointing tracks consumed files. An assertion reconciles the count with the eligible source period.

### Planned Synapse SQL

```sql
SELECT TOP 10 * FROM dbo.products ORDER BY sales_gbp DESC;
SELECT * FROM dbo.monthly_sales ORDER BY month;
SELECT * FROM dbo.retention_metrics;
```

The view definitions in synapse/analytics.sql use OPENROWSET on Gold Parquet files. They have not executed on Azure Synapse because the workspace could not be provisioned.

## Security and operations

ADF uses its scoped managed identity. ADLS public blob access is disabled. The storage credential is placed in a private Databricks secret scope and read with dbutils.secrets.get. No account keys or tokens are included in this repository. The job used Standard_D4s_v3, DBR 15.4 LTS, Spark 3.5 and a single-node cluster. The resource group is in Southeast Asia. The student's credit expires January 7, 2027, and no always-running compute is required.

## References

1. UCI Machine Learning Repository, Online Retail II, https://archive.ics.uci.edu/dataset/502/online+retail+ii
2. Microsoft Azure Architecture Center, https://learn.microsoft.com/en-us/azure/architecture/databases/architecture/azure-data-factory-on-azure-landing-zones-baseline
3. Azure Databricks Job activity, https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-job
4. Apache Spark Structured Streaming, https://spark.apache.org/docs/latest/streaming/
5. Azure Synapse SQL, https://learn.microsoft.com/en-us/azure/synapse-analytics/sql/overview-architecture
# Live Azure interface evidence (26 December 2026)

The [Azure resource group](screenshots/azure-resources.jpg) and [Cloud Shell resource inventory](screenshots/azure-cloud-shell.jpg) confirm the three provisioned services. The [Databricks task list](screenshots/databricks-tasks.jpg), [batch notebook run](screenshots/databricks-batch-notebook.jpg) and [streaming notebook run](screenshots/databricks-stream-notebook.jpg) show the successful executions and their code. These captures are also embedded in the repository README.

