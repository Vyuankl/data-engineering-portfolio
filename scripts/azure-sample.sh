#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .runtime
target=.runtime/azure-code-prefix.csv
api=https://api.github.com/repos/Azure/AzurePublicDataset/releases/assets/436400338
curl -fsSL --retry 2 --max-time 90 --range 0-349999 --max-filesize 350000 \
  -H 'Accept: application/octet-stream' "$api?sample=$(date +%s)" -o "$target.part"
python3 - "$target.part" "$target" <<'PY'
import csv
import sys
from pathlib import Path

partial, target = map(Path, sys.argv[1:])
data = partial.read_bytes()
last_newline = data.rfind(b"\n")
if last_newline < 0:
    raise ValueError("Sample has no complete CSV records")
partial.write_bytes(data[:last_newline + 1])
with partial.open(newline="") as source:
    rows = csv.DictReader(source)
    expected = ["TIMESTAMP", "ContextTokens", "GeneratedTokens"]
    if rows.fieldnames != expected or next(rows, None) is None:
        raise ValueError("Expected the Azure inference trace header and data")
partial.replace(target)
PY
wc -l "$target"
