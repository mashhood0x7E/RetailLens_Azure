# Azure project runbook

## Verify the actual copy

```bash
az datafactory pipeline-run show -g rg-retaillens-azure --factory-name retaillens233807-adf --run-id fb2c85c8-0068-11f2-acea-00155df9a093
az storage blob show --account-name retaillens233807lake --container-name lake --name bronze/transactions.csv --auth-mode key --query properties.contentLength
```

The Bronze file is the canonical input for the Databricks notebook. The supplied manifest contains the official workbook checksum and verifies the 1,067,371 lines. The full source is preserved in the landing container.

## Demonstration

1. Show Azure resource group and storage hierarchy.
2. Show Data Factory monitoring and the succeeded copy activity.
3. Show Databricks batch and replay notebooks and their real job output when available.
4. Query Gold views in Synapse Studio once the region constraint is resolved.
5. Show the dashboard generated from Gold analytics.

## Cost controls

Use a single-node job cluster for this 117 MB normalized CSV and a bounded batch/stream run. Check Cost Management after any compute activity. A job cluster stops when the task completes. Use the built-in serverless SQL endpoint for queries. Retain deployment and run evidence before the subscription expires. Avoid leaving an interactive cluster or streaming producer running continuously.

The Synapse deployment is pending by user decision after unsuccessful validation in every permitted region. No support request was submitted.
