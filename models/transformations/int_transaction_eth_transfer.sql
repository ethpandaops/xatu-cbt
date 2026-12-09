---
table: int_transaction_eth_transfer
type: incremental
interval:
  type: block
  max: 10000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - transfer
  - glamsterdam
  - eip7708
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
-- One row per EIP-7708 ETH Transfer log: from Glamsterdam every transfer of a non-zero ETH value, including one
-- a contract makes inside a call, emits an ERC-20-shaped Transfer log from the system address 0xff...fe. Before,
-- internal transfers were only visible in traces. A network before the fork has no such logs and no rows here.
--
-- topic1 and topic2 hold the sender and recipient, and data the amount in wei. Logs are deduplicated by
-- (block_number, transaction_hash, log_index), because FINAL misses copies of a log that carry a different
-- internal_index.
--
-- The external models only report their min and max block, and Cannon can still be writing between them. CBT
-- never goes back to a processed range, so this first statement fails the task, and CBT retries it, while the
-- logs or blocks have not reached the end of the range.
SELECT throwIf(
    (
        SELECT count() = 0
        FROM (
            SELECT 1
            FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }}
            WHERE block_number >= {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
            LIMIT 1
        )
    )
    OR (
        SELECT count() = 0
        FROM (
            SELECT 1
            FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
            WHERE block_number >= {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
            LIMIT 1
        )
    ),
    'canonical_execution_logs or canonical_execution_block has not reached the end of this range, waiting for Cannon to write it'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    transfers AS (
        SELECT
            block_number,
            toUInt32(any(transaction_index)) AS transaction_index,
            transaction_hash,
            toUInt32(log_index) AS log_index,
            concat('0x', substring(ifNull(any(topic1), ''), 27, 40)) AS sender,
            concat('0x', substring(ifNull(any(topic2), ''), 27, 40)) AS recipient,
            reinterpretAsUInt256(reverse(unhex(substring(any(data), 3)))) AS value
        FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND address = '0xfffffffffffffffffffffffffffffffffffffffe'
            AND topic0 = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
        GROUP BY block_number, transaction_hash, log_index
    ),
    blocks AS (
        SELECT
            block_number,
            block_date_time
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    t.block_number AS block_number,
    b.block_date_time AS block_date_time,
    t.transaction_index AS transaction_index,
    t.transaction_hash AS transaction_hash,
    t.log_index AS log_index,
    t.sender AS sender,
    t.recipient AS recipient,
    t.value AS value
FROM transfers AS t
GLOBAL INNER JOIN blocks AS b ON b.block_number = t.block_number
SETTINGS parallel_distributed_insert_select = 0
