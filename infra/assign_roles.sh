#!/usr/bin/env bash
set -euo pipefail
RG=rg-retaillens-azure
ADF=retaillens233807-adf
SA=retaillens233807lake
DB=retaillens233807-dbx
storage_id=$(az storage account show -g "$RG" -n "$SA" --query id -o tsv)
factory_id=$(az datafactory show -g "$RG" --factory-name "$ADF" --query identity.principalId -o tsv)
workspace_id=$(az databricks workspace show -g "$RG" -n "$DB" --query id -o tsv)
az role assignment create --assignee-object-id "$factory_id" --assignee-principal-type ServicePrincipal --role 'Storage Blob Data Contributor' --scope "$storage_id" --only-show-errors
az role assignment create --assignee-object-id "$factory_id" --assignee-principal-type ServicePrincipal --role Contributor --scope "$workspace_id" --only-show-errors
