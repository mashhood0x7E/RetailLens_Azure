# Five-minute recording plan

Use the live Azure portal, ADF Monitor, Databricks run, and local dashboard. The presentation supports narration, and the recording should show working software.

| Time | Screen | Narration |
|---|---|---|
| 0:00–0:30 | Title slide and architecture | Introduce your name, course, project title, retail problem and Azure stack. Explain the questions about sales, retention and replay. |
| 0:30–1:05 | Azure resource group and Storage Browser | Show landing and lake containers, manifest, Bronze file and Silver/Gold directories. Explain that the workbook contains 1,067,371 actual rows from two worksheets. |
| 1:05–1:45 | ADF Studio Monitor | Open RetailLensBatch successful run and CopyHistoricalTransactions details. Explain the binary copy from landing to Bronze, measured 117.5 MB, and managed identity. Explain the linked job's ingress failure accurately. |
| 1:45–2:50 | Databricks Jobs, successful run and notebook | Open the two-task run and batch code. Show deduplication, positive sale filter, Delta write, chronological training/test split and model output. |
| 2:50–3:25 | Databricks stream task and its checkpoint | Show readStream, availableNow and the successful replay. Explain 81,726 invoice lines across 26 days. |
| 3:25–4:25 | HTML dashboard | Show sales peak, product ranking, country sales and observed customer segments. Hover over a chart. The model reached 66.2% accuracy and 0.729 AUC. |
| 4:25–4:55 | Synapse SQL script and status | Explain the intended SQL-on-Parquet serving layer and regional Azure restrictions. Summarize the verified results and next steps. |

If every group member is participating, each person should narrate their actual contribution. Use the genuine run and code. A fresh job may take more than 15 minutes because compute must start, so keep the recorded successful run available for the five-minute recording.

## Links and evidence

- Azure Portal: https://portal.azure.com/
- ADF Studio: https://adf.azure.com/
- Databricks workspace: https://adb-7405612312047964.4.azuredatabricks.net/
- Verified Databricks job run: https://adb-7405612312047964.4.azuredatabricks.net/jobs/540003540097745/runs/673573511495751?o=7405612312047964
- Dashboard: ../dashboard/index.html
