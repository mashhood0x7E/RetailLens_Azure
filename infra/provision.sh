#!/usr/bin/env bash
set -euo pipefail
RG=rg-retaillens-azure
LOC=southeastasia
SA=retaillens233807lake
ADF=retaillens233807-adf
DB=retaillens233807-dbx
SYN=retaillens233807-syn
az group create -n "$RG" -l "$LOC"
for provider in Microsoft.Storage Microsoft.DataFactory Microsoft.Databricks Microsoft.Synapse Microsoft.Sql Microsoft.Compute Microsoft.Network; do
  az provider register --namespace "$provider" --wait
done
az storage account create -g "$RG" -n "$SA" -l "$LOC" --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false --min-tls-version TLS1_2
for container in landing lake synapse; do
  az storage container create --account-name "$SA" --name "$container" --auth-mode key --only-show-errors
done
az datafactory create -g "$RG" --factory-name "$ADF" -l "$LOC"
az databricks workspace create -g "$RG" -n "$DB" -l "$LOC" --sku premium
az synapse workspace create -g "$RG" -n "$SYN" -l "$LOC" --storage-account "$SA" --file-system synapse --sql-admin-login-user retailadmin --sql-admin-login-password "Aa1-$(openssl rand -hex 20)"

