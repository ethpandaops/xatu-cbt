#!/usr/bin/env bash
#
# Export a test's external tables from a Xatu ClickHouse to parquet fixtures,
# and point the test at them: files up to --max-local-bytes go under
# tests/<network>/fixtures/<model>/ and are referenced by path; larger files are
# left in --upload-dir and referenced at --upload-url-prefix, to be uploaded to
# data.ethpandaops.io.
#
# Usage:
#   ./scripts/export_fixtures.sh --network mainnet --model fct_block \
#     --slot-start 12145370 --slot-end 12145390 \
#     --block-start 22923418 --block-end 22923437 \
#     --clickhouse-url "https://user:pass@clickhouse.example:8443"
#
# Tables come from the test's external_data, or --tables a,b,c. Each table is
# filtered by meta_network_name and by the column its external model's
# interval type maps to: slot (slot), block (block_number), entity (index).

set -euo pipefail

NETWORK=""
MODEL=""
TABLES=""
SLOT_START=""
SLOT_END=""
BLOCK_START=""
BLOCK_END=""
CLICKHOUSE_URL="${CLICKHOUSE_URL:-http://localhost:8123}"
DATABASE="default"
MAX_LOCAL_BYTES=1048576
UPLOAD_DIR="output/upload"
UPLOAD_URL_PREFIX="https://data.ethpandaops.io/xatu-cbt/tests"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --network) NETWORK="$2"; shift 2 ;;
        --model) MODEL="$2"; shift 2 ;;
        --tables) TABLES="$2"; shift 2 ;;
        --slot-start) SLOT_START="$2"; shift 2 ;;
        --slot-end) SLOT_END="$2"; shift 2 ;;
        --block-start) BLOCK_START="$2"; shift 2 ;;
        --block-end) BLOCK_END="$2"; shift 2 ;;
        --clickhouse-url) CLICKHOUSE_URL="$2"; shift 2 ;;
        --database) DATABASE="$2"; shift 2 ;;
        --max-local-bytes) MAX_LOCAL_BYTES="$2"; shift 2 ;;
        --upload-dir) UPLOAD_DIR="$2"; shift 2 ;;
        --upload-url-prefix) UPLOAD_URL_PREFIX="$2"; shift 2 ;;
        -h|--help) sed -n '2,/^$/p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "Unknown argument: $1" >&2; exit 1 ;;
    esac
done

if [[ -z "$NETWORK" || -z "$MODEL" ]]; then
    echo "--network and --model are required" >&2
    exit 1
fi

TEST_FILE="tests/$NETWORK/models/$MODEL.yaml"
if [[ ! -f "$TEST_FILE" ]]; then
    echo "No test definition at $TEST_FILE" >&2
    exit 1
fi

if [[ -z "$TABLES" ]]; then
    TABLES=$(yq -r '.external_data | keys | join(",")' "$TEST_FILE")
fi

# Prints the column a table is filtered by, from its external model's interval type.
partition_column() {
    local model_file interval_type
    model_file=$(ls "models/external/$1".* 2>/dev/null | head -1 || true)
    interval_type=""
    if [[ -n "$model_file" ]]; then
        interval_type=$(sed -n '/^---$/,/^---$/p' "$model_file" | awk '/^ *type:/ {print $2; exit}')
    fi
    case "$interval_type" in
        block) echo "block_number" ;;
        entity) echo "index" ;;
        *) echo "slot" ;;
    esac
}

# Prints the range for a partition column.
range_for() {
    case "$1" in
        block_number)
            [[ -n "$BLOCK_START" && -n "$BLOCK_END" ]] || { echo "--block-start/--block-end needed for $2" >&2; exit 1; }
            echo "$BLOCK_START AND $BLOCK_END" ;;
        slot)
            [[ -n "$SLOT_START" && -n "$SLOT_END" ]] || { echo "--slot-start/--slot-end needed for $2" >&2; exit 1; }
            echo "$SLOT_START AND $SLOT_END" ;;
        *) echo "" ;;
    esac
}

LOCAL_DIR="tests/$NETWORK/fixtures/$MODEL"
mkdir -p "$LOCAL_DIR" "$UPLOAD_DIR/$NETWORK/$MODEL"

IFS=',' read -ra TABLE_LIST <<< "$TABLES"
for table in "${TABLE_LIST[@]}"; do
    column=$(partition_column "$table")
    range=$(range_for "$column" "$table")
    where="meta_network_name = '$NETWORK'"
    if [[ -n "$range" ]]; then
        where="$where AND $column BETWEEN $range"
    fi

    out="$UPLOAD_DIR/$NETWORK/$MODEL/$table.parquet"
    curl -sSf --data-binary "SELECT * FROM \`$DATABASE\`.\`$table\` WHERE $where FORMAT Parquet" \
        "$CLICKHOUSE_URL/" -o "$out"
    size=$(stat -c %s "$out")

    if [[ "$size" -le "$MAX_LOCAL_BYTES" ]]; then
        mv "$out" "$LOCAL_DIR/$table.parquet"
        url="fixtures/$MODEL/$table.parquet"
    else
        url="$UPLOAD_URL_PREFIX/$NETWORK/$MODEL/$table.parquet"
    fi

    TABLE="$table" URL="$url" yq -i -I4 '.external_data[strenv(TABLE)].url = strenv(URL) |
        .external_data[strenv(TABLE)].network_column = (.external_data[strenv(TABLE)].network_column // "meta_network_name")' "$TEST_FILE"
    echo "$table: $size bytes, $column filter -> $url"
done
