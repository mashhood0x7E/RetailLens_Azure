# RetailLens Azure

**End-to-End Azure Data Engineering and Analytics (Data Factory, Databricks & Synapse)**

A separate Azure-native retail engineering project using the full UCI Online Retail II workbook. The project uses Azure Data Factory, ADLS Gen2 and Databricks with a planned Synapse SQL serving layer.

## Live deployment status as of 25 December 2026

| Stage | Status |
|---|---|
| UCI download and normalization | Verified, 1,067,371 invoice rows |
| Azure Data Lake Storage Gen2 | Provisioned; official workbook, manifest, normalized CSV uploaded |
| Azure Data Factory binary copy | Succeeded, 117,503,834 bytes copied to bronze |
| Azure Databricks workspace | Provisioned and batch + streaming job succeeded |
| Delta Silver/Gold, ML, streaming replay | Succeeded; outputs and model metrics exported |
| ADF Databricks job trigger | Published; copy succeeded, job invocation blocked by ingress policy (9512) |
| Azure Synapse Serverless SQL | Blocked by student subscription regional availability |
| Analytics dashboard | Generated from measured Azure Gold Parquet |

Measured cloud evidence is in [evidence](evidence/). The ADF copy and Databricks batch/stream job ran successfully as separate operations. The combined pipeline failed on the Databricks call because workspace ingress policy rejected it; Synapse provisioning was rejected in all allowed regions. Azure subscription credits expire on 7 January 2027. No dedicated SQL or Spark pool has been created.

## Architecture

```mermaid
flowchart LR
    A[UCI full workbook] --> B[Landing container]
    B --> C[ADF Copy]
    C --> D[Bronze CSV]
    D --> E[Databricks PySpark]
    E --> F[Silver Delta sales and invoices]
    F --> G[Gold Delta and Parquet]
    F --> H[Structured Streaming historical replay]
    H --> G
    G -. planned .-> I[Synapse serverless SQL]
    G --> K[Verified Plotly dashboard]
    I --> J[BI dashboards]
```

The streaming notebook replays historical transactions as files, exercising Spark Structured Streaming with bounded processing and checkpointing. It is a historical replay. Event Hubs is an optional extension once the core services are available.

## Resources

- Resource group: rg-retaillens-azure
- Region: Southeast Asia
- Data lake: retaillens233807lake
- Data Factory: retaillens233807-adf
- Databricks: retaillens233807-dbx
- Synapse workspace target: retaillens233807-syn

## Azure deployment screenshots

### Azure Portal — provisioned resource group

![Azure resource group showing Data Factory, Databricks and storage](docs/screenshots/azure-resources.jpg)

### Azure Cloud Shell — resource verification

![Azure CLI resource inventory from the live resource group](docs/screenshots/azure-cloud-shell.jpg)

### Azure Data Factory — successful ingestion

![ADF Monitor showing the completed ingestion pipeline](docs/screenshots/adf-monitor.jpg)

### Azure Databricks — successful job graph

![Databricks job graph showing batch and streaming tasks](docs/screenshots/databricks-run.jpg)

### Databricks — task execution and compute status

![Both Databricks notebook tasks succeeded and the cluster terminated](docs/screenshots/databricks-tasks.jpg)

### Databricks — executed batch and streaming notebooks

![Successful PySpark batch notebook execution](docs/screenshots/databricks-batch-notebook.jpg)

![Successful Spark Structured Streaming notebook execution](docs/screenshots/databricks-stream-notebook.jpg)

### Analytics dashboard — measured Gold results

![Interactive dashboard generated from Azure Gold Parquet](docs/screenshots/dashboard.jpg)

The screenshots show the actual deployed resources and the recorded pipeline executions. See [technical implementation](docs/implementation.md) for the architecture, code snippets and remaining deployment limitations.

## Reproduce and run

Use Azure Cloud Shell Bash or a local Azure CLI with an authenticated subscription. Install the datafactory and databricks CLI extensions if necessary. The region must support all target resource types and have sufficient VM quota.

1. Run infra/provision.sh to create resources. If Synapse returns a region provisioning error, request regional access through Azure Support. Choose a supported region.
2. Run scripts/ingest.sh from the project root to download and normalize the original workbook and upload it. The ingestion script checks the full row count, source sheets, file size and SHA-256.
3. Assign the ADF system-managed identity Storage Blob Data Contributor on the storage account. Use infra/deploy_adf.py --copy-only to create and validate the binary landing-to-bronze pipeline.
4. Complete the first Databricks workspace sign-in. Run infra/deploy_databricks.py to upload the notebooks and set the storage credential in a private Databricks secret scope. Use an appropriately sized single-node job cluster.
5. Give the ADF managed identity Contributor on the Databricks Azure workspace resource and permission to run the Databricks job. Run infra/connect_job.py to publish RetailLensEndToEnd, which copies the historical transactions and invokes the existing two-task job. The replay task depends on the batch task and uses the same ephemeral job cluster.
6. Grant the signed-in analyst Storage Blob Data Reader on the lake, configure the Synapse workspace managed identity and Entra SQL administrator, then execute synapse/analytics.sql in the built-in serverless SQL pool. Use only permitted client firewall IPs.
7. Connect Power BI Desktop to the SQL endpoint and build reports from the views. For a portable dashboard, download the actual Gold Parquet directories and run python dashboard/build_dashboard.py data/gold/parquet dashboard/index.html.

## Data engineering choices

Raw data stays in the landing and bronze layers. Silver applies type normalization, cancellation handling, non-merchandise filtering, deduplication and separate treatment of missing customer IDs. Gold publishes product, monthly, country, quality and customer analytics in Delta format and interoperable Parquet.

Retention uses a 180-day lookback, 60-day labels, five historical training cutoffs and a September 2011 holdout. The notebook reports model accuracy and ROC AUC. The descriptive frequency/recency segments are simple rules and are labeled accordingly.

ADF uses a managed identity. Storage public access is disabled and the Databricks storage credential is set via its secrets API. The account connection data is not committed. The project uses single-node ephemeral jobs and a serverless SQL plan to limit credit consumption.

Dataset source: [UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii), CC BY 4.0.



## Verified results and documentation

- [Interactive dashboard](dashboard/index.html)
- [Technical architecture, walkthrough and snippets](docs/implementation.md)
- [Report (PDF)](docs/CS323L_RetailLens_Azure_Report.pdf) and [editable Word report](docs/CS323L_RetailLens_Azure_Report.docx)
- [Presentation](docs/RetailLens_Azure_Presentation.pptx) and [five-minute recording plan](docs/demo.md)
- [Databricks run evidence](evidence/databricks_run.json) and [provisioning status](evidence/provisioning_status.json)

The December 25, 2026 run processed 1,067,371 raw lines, retained 1,003,214 eligible merchandise lines and built 39,516 invoices. The September 2011 holdout contained 2,768 customers. Logistic regression reached 66.2% accuracy and ROC AUC 0.729. Historical November 2011 replay processed 81,726 eligible sales lines in 26 daily windows.

