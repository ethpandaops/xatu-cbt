#!/usr/bin/env bash
#
# Export a test's external tables from a Xatu ClickHouse to parquet fixtures,
# and point the test at them: files up to --max-local-bytes go under
# tests/<network>/fixtures/<model>/ and are referenced by path; larger files are
# left in --upload-dir and referenced at --upload-url-prefix, to be uploaded to
# data.ethpandaops.io. Uploaded names carry a hash of their contents, so a new
# export never replaces a file another test already reads.
#
# Usage:
#   ./scripts/export_fixtures.sh --network mainnet --model fct_block \
#     --slot-start 12145370 --slot-end 12145390 \
#     --block-start 22923418 --block-end 22923437 \
#     --clickhouse-url "https://user:pass@clickhouse.example:8443"
#
# Tables come from the test's external_data, or --tables a,b,c. Each table is
# read from the database and table its external model names, and filtered by
# meta_network_name and by the column its bounds query takes max() of: block
# models by --block-start/--block-end, slot models by the wall-clock time of
# --slot-start/--slot-end (whole epochs for epoch_start_date_time). Other
# interval types are exported whole.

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
GENESIS_TIMESTAMP=""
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
        --genesis-timestamp) GENESIS_TIMESTAMP="$2"; shift 2 ;;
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

for value in "$NETWORK" "$MODEL" "$DATABASE" ${TABLES//,/ }; do
    [[ "$value" =~ ^[a-z0-9_]+$ ]] || { echo "Invalid name: $value" >&2; exit 1; }
done

for value in "$SLOT_START" "$SLOT_END" "$BLOCK_START" "$BLOCK_END" "$GENESIS_TIMESTAMP" "$MAX_LOCAL_BYTES"; do
    [[ -z "$value" || "$value" =~ ^[0-9]+$ ]] || { echo "Invalid number: $value" >&2; exit 1; }
done

if [[ -z "$GENESIS_TIMESTAMP" ]]; then
    case "$NETWORK" in
        mainnet) GENESIS_TIMESTAMP=1606824023 ;;
        sepolia) GENESIS_TIMESTAMP=1655733600 ;;
        hoodi) GENESIS_TIMESTAMP=1742213400 ;;
    esac
fi

TEST_FILE="tests/$NETWORK/models/$MODEL.yaml"
if [[ ! -f "$TEST_FILE" ]]; then
    echo "No test definition at $TEST_FILE" >&2
    exit 1
fi

if [[ -z "$TABLES" ]]; then
    TABLES=$(yq -r '.external_data | keys | join(",")' "$TEST_FILE")
fi

# Prints a frontmatter key of an external model.
frontmatter() {
    sed -n '/^---$/,/^---$/p' "models/external/$1.sql" 2>/dev/null | awk -v key="$2" '$1 == key":" {print $2; exit}'
}

# Prints the WHERE condition that limits a table to the window.
window_filter() {
    local model_file="models/external/$1.sql" interval_type column start end
    interval_type=$(sed -n '/^---$/,/^---$/p' "$model_file" 2>/dev/null | awk '/^ *type:/ {print $2; exit}')
    column=$(grep -oE 'max\(`?[a-z_]+`?\)' "$model_file" 2>/dev/null | head -1 | tr -d '`' | sed -E 's/max\((.*)\)/\1/')
    case "$interval_type" in
        block)
            [[ -n "$BLOCK_START" && -n "$BLOCK_END" ]] || { echo "--block-start/--block-end needed for $1" >&2; exit 1; }
            echo "$column BETWEEN $BLOCK_START AND $BLOCK_END" ;;
        slot)
            [[ -n "$column" ]] || return 0
            [[ -n "$SLOT_START" && -n "$SLOT_END" && -n "$GENESIS_TIMESTAMP" ]] ||
                { echo "--slot-start/--slot-end (and --genesis-timestamp off mainnet, sepolia and hoodi) needed for $1" >&2; exit 1; }
            start=$SLOT_START
            if [[ "$column" == "epoch_start_date_time" ]]; then
                start=$(( SLOT_START - SLOT_START % 32 ))
            fi
            end=$(( GENESIS_TIMESTAMP + (SLOT_END + 1) * 12 - 1 ))
            echo "$column BETWEEN fromUnixTimestamp($(( GENESIS_TIMESTAMP + start * 12 ))) AND fromUnixTimestamp($end)" ;;
    esac
}

query() {
    curl -sSf --data-binary "$1" "$CLICKHOUSE_URL/?wait_end_of_query=1" "${@:2}"
}

LOCAL_DIR="tests/$NETWORK/fixtures/$MODEL"
mkdir -p "$LOCAL_DIR" "$UPLOAD_DIR/$NETWORK/$MODEL"

IFS=',' read -ra TABLE_LIST <<< "$TABLES"
for table in "${TABLE_LIST[@]}"; do
    source_db=$(frontmatter "$table" database)
    source_table=$(frontmatter "$table" table)
    from="\`${source_db:-$DATABASE}\`.\`${source_table:-$table}\`"
    where="meta_network_name = '$NETWORK'"
    filter=$(window_filter "$table")
    if [[ -n "$filter" ]]; then
        where="$where AND $filter"
    fi

    rows=$(query "SELECT count() FROM $from WHERE $where")
    if [[ "$rows" -eq 0 ]]; then
        echo "$table: no rows in $from WHERE $where" >&2
        exit 1
    fi

    out="$UPLOAD_DIR/$NETWORK/$MODEL/$table.parquet"
    query "SELECT * FROM $from WHERE $where FORMAT Parquet" -o "$out"
    size=$(wc -c < "$out")

    if [[ "$size" -le "$MAX_LOCAL_BYTES" ]]; then
        mv "$out" "$LOCAL_DIR/$table.parquet"
        url="fixtures/$MODEL/$table.parquet"
    else
        name="$table-$(sha256sum "$out" | cut -c1-12).parquet"
        mv "$out" "$UPLOAD_DIR/$NETWORK/$MODEL/$name"
        rm -f "$LOCAL_DIR/$table.parquet"
        url="$UPLOAD_URL_PREFIX/$NETWORK/$MODEL/$name"
    fi

    TABLE="$table" URL="$url" yq -i -I4 '.external_data[strenv(TABLE)].url = strenv(URL) |
        .external_data[strenv(TABLE)].network_column = (.external_data[strenv(TABLE)].network_column // "meta_network_name")' "$TEST_FILE"
    echo "$table: $rows rows, $size bytes, ${filter:-no window filter} -> $url"
done
