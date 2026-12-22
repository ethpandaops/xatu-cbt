#!/bin/bash
#
# Collects dim_client_release and dim_client_commit from GitHub with the models' own scripts and writes them as
# parquet snapshots for tests/mainnet/snapshots.yaml, named with today's date. Run it after any schema change to either
# table. Upload each refresh to s3://xatu-cbt/tests/mainnet/ under its new name, never over an older file (the test
# parquet cache keys files by URL and would keep the old copy), then point snapshots.yaml at the new URLs.
#
# Usage:
#   GITHUB_TOKEN=... ./scripts/export_client_release_snapshots.sh ./output

set -euo pipefail

OUTPUT_DIR=$(mkdir -p "${1:?usage: $0 output_dir}" && cd "$1" && pwd)
SCRIPTS_DIR="$(cd "$(dirname "$0")/../models/scripts" && pwd)"
DATE=$(date -u +%Y%m%d)

python3 - "$SCRIPTS_DIR" "$OUTPUT_DIR" <<'EOF'
import json, os, sys
from datetime import datetime, timezone

scripts_dir, output_dir = sys.argv[1:]
sys.path.insert(0, scripts_dir)
import dim_client_commit
import dim_client_release

task_start = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
for table, rows in (
    ("dim_client_release", dim_client_release.build_rows(task_start, os.environ.get("GITHUB_TOKEN", ""), {})),
    ("dim_client_commit", dim_client_commit.build_rows(task_start)),
):
    with open(os.path.join(output_dir, f"{table}.jsonl"), "w") as f:
        f.writelines(json.dumps(row) + "\n" for row in rows)
EOF

docker run --rm --user "$(id -u):$(id -g)" -v "$OUTPUT_DIR:/data" -w /data "clickhouse/clickhouse-server:${CLICKHOUSE_VERSION:-26.2.5.45}" clickhouse local --session_timezone UTC -q "
SELECT * FROM file('dim_client_release.jsonl', JSONEachRow,
  'updated_date_time DateTime, client String, layer String, version String, tag String, commit_sha String,
   release_date Nullable(DateTime), prerelease Bool, repository String, name String, html_url String, is_latest Bool')
ORDER BY client, commit_sha, tag
INTO OUTFILE 'dim_client_release_$DATE.parquet' TRUNCATE FORMAT Parquet;

SELECT * FROM file('dim_client_commit.jsonl', JSONEachRow,
  'updated_date_time DateTime, client String, layer String, repository String, commit_sha String, commit_date DateTime,
   base_tag String, base_version String, commits_since_base UInt32, is_tagged Bool')
ORDER BY client, commit_sha
INTO OUTFILE 'dim_client_commit_$DATE.parquet' TRUNCATE FORMAT Parquet;
"

rm "$OUTPUT_DIR"/dim_client_release.jsonl "$OUTPUT_DIR"/dim_client_commit.jsonl
ls -l "$OUTPUT_DIR"/dim_client_release_"$DATE".parquet "$OUTPUT_DIR"/dim_client_commit_"$DATE".parquet
