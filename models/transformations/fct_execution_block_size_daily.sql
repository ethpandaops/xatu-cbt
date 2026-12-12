---
table: fct_execution_block_size_daily
type: incremental
interval:
  type: block
  max: 100000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 5m"
tags:
  - daily
  - execution
  - block
  - size
dependencies:
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily RLP size of execution blocks against the EIP-7934 cap, as gas limits rise.
--
-- size is the RLP-encoded block the node serves. EIP-7934 rejects a block above MAX_RLP_BLOCK_SIZE, 10 MiB less
-- a 2 MiB margin for the beacon block around it, which is 8,388,608 bytes. Only blocks with a size count: xatu
-- collects it from v2.2.0, so blocks collected before that have none.
--
-- The block range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row. int_execution_block_by_date finds the blocks of
-- those days.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(min(block_date_time)) AS min_day,
            toDate(max(block_date_time)) AS max_day
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND block_number > 0
    ),
    block_range AS (
        SELECT
            min(block_number) AS min_block,
            max(block_number) AS max_block
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_day FROM day_bounds)
            AND block_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    ),
    blocks AS (
        SELECT
            block_date_time,
            assumeNotNull(size) AS size,
            gas_used
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min_block FROM block_range) AND (SELECT max_block FROM block_range)
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND size IS NOT NULL
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDate(block_date_time) AS day_start_date,
    toUInt32(count()) AS block_count,
    sum(size) AS total_size,
    toUInt64(round(avg(size))) AS avg_size,
    toUInt64(round(quantile(0.50)(size))) AS p50_size,
    toUInt64(round(quantile(0.95)(size))) AS p95_size,
    max(size) AS max_size,
    round(max(size) / 8388608, 6) AS max_size_cap_share,
    round(sum(size) / greatest(sum(gas_used), 1) * 1000000, 4) AS bytes_per_mgas
FROM blocks
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
