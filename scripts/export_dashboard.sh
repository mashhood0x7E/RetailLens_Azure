#!/usr/bin/env bash
set -euo pipefail
SA=retaillens233807lake
mkdir -p data
az storage blob download-batch --account-name "$SA" --source lake --destination data --pattern 'gold/parquet/*.parquet' --auth-mode key --only-show-errors
python dashboard/build_dashboard.py data/gold/parquet dashboard/index.html
