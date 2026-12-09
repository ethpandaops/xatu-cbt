---
table: fct_eth_transfer_daily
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
  - transfer
  - glamsterdam
  - eip7708
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily ETH moved, from the EIP-7708 Transfer logs: from Glamsterdam every transfer of a non-zero ETH value,
-- including one a contract makes inside a call, emits an ERC-20-shaped Transfer log from the system address
-- 0xff...fe. Before, internal transfers were only visible in traces.
--
-- topic1 and topic2 hold the sender and recipient, and data the amount in wei. A network before the fork has no
-- such logs and no rows here.
--
-- Logs are deduplicated by (block_number, transaction_hash, log_index), because FINAL misses copies of a log that
-- carry a different internal_index.
--
-- The block range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- blocks and the ReplacingMergeTree keeps the latest row.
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
    days AS (
        SELECT
            block_number,
            toDate(block_date_time) AS day_start_date
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} - 7200 AND {{ .bounds.end }} + 7200
            AND toDate(block_date_time) BETWEEN (SELECT min_day FROM day_bounds) AND (SELECT max_day FROM day_bounds)
    ),
    transfers AS (
        SELECT
            block_number,
            transaction_hash,
            log_index,
            concat('0x', substring(any(topic1), 27, 40)) AS sender,
            concat('0x', substring(any(topic2), 27, 40)) AS recipient,
            reinterpretAsUInt256(reverse(unhex(substring(any(data), 3)))) AS value
        FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND address = '0xfffffffffffffffffffffffffffffffffffffffe'
            AND topic0 = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
        GROUP BY block_number, transaction_hash, log_index
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day_start_date AS day_start_date,
    toUInt32(count()) AS transfer_count,
    toUInt32(uniqExact(t.transaction_hash)) AS transaction_count,
    sum(t.value) AS value,
    toUInt32(uniqExact(t.sender)) AS sender_count,
    toUInt32(uniqExact(t.recipient)) AS recipient_count
FROM transfers AS t
GLOBAL INNER JOIN days AS d ON d.block_number = t.block_number
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
