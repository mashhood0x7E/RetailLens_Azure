#!/usr/bin/env bash
set -euo pipefail
SA=retaillens233807lake
mkdir -p data
curl -fL 'https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip' -o data/online-retail.zip
unzip -o data/online-retail.zip -d data
python3 -m pip install openpyxl
python3 scripts/normalize.py data/online_retail_II.xlsx data
for file in transactions.csv manifest.json online_retail_II.xlsx; do
  az storage blob upload --account-name "$SA" --container-name landing --name "$file" --file "data/$file" --auth-mode key --overwrite true --only-show-errors
done
