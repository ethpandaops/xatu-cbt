---
table: int_block_gas_dimension
type: incremental
interval:
  type: block
  max: 10000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 1m"
tags:
  - execution
  - gas
  - glamsterdam
  - eip8037
dependencies:
  - "{{external}}.canonical_execution_transaction_gas"
  - "{{external}}.canonical_execution_block"
---
-- One row per block with the EIP-8037 split of its gas into the execution and the state dimension.
--
-- After Glamsterdam a block's gas_used is max(sum of execution gas, sum of state gas) over its transactions
-- (EIP-8037 with EIP-7778, which stops refunds counting at block level), and the base fee follows whichever
-- dimension binds. canonical_execution_transaction_gas is the only place the split exists, so this is where
-- state-gas utilisation against its target can be read, the evidence the Hegota decision on recalibrating
-- the cost per state byte (EIP-8368 or EIP-8372) waits on.
--
-- Every block with rows in canonical_execution_transaction_gas has a row here. split_transaction_count counts
-- the rows that carry both dimensions: none before the fork, and none when the tracing node did not report the
-- EIP-8037 fields, which some clients don't. bottleneck is 'none' for such a block, and the hourly and daily
-- models count it apart rather than average it in. header_reconciles is only checked when every row of the
-- block carries a split, because sum() skips NULLs and a missing value would look like a mismatch.
--
-- state_bytes divides the state gas by the EIP-8037 cost per state byte (1530), so it is the number of new
-- state bytes the block paid for: 120 per new account, 64 per new storage slot, the code bytes of a deployment
-- and 23 per new EIP-7702 delegation.
--
-- The external models only report their min and max block, and Cannon can still be writing between them,
-- e.g. while it backfills. CBT never goes back to a processed range, so this first statement fails the task,
-- and CBT retries it, while a block from the first one with gas rows in the range onwards used gas but has no
-- gas rows yet.
SELECT throwIf(
    (
        SELECT count()
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND gas_used > 0
            AND block_number >= (
                SELECT min(block_number)
                FROM {{ index .dep "{{external}}" "canonical_execution_transaction_gas" "helpers" "from" }}
                WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                    AND meta_network_name = '{{ .env.NETWORK }}'
            )
            AND block_number GLOBAL NOT IN (
                SELECT block_number
                FROM {{ index .dep "{{external}}" "canonical_execution_transaction_gas" "helpers" "from" }}
                WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                    AND meta_network_name = '{{ .env.NETWORK }}'
            )
    ) > 0,
    'canonical_execution_transaction_gas has a hole in this range, waiting for Cannon to write it'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    transaction_dimensions AS (
        SELECT
            block_number,
            toUInt32(count()) AS transaction_count,
            toUInt32(countIf(execution_gas_used IS NOT NULL AND state_gas_used IS NOT NULL)) AS split_transaction_count,
            sum(ifNull(execution_gas_used, 0)) AS execution_gas_sum,
            sum(ifNull(state_gas_used, 0)) AS state_gas_sum,
            sum(ifNull(gas_refund, 0)) AS execution_gas_refund_sum,
            sum(gas_used) AS receipt_gas_sum,
            max(ifNull(state_gas_used, 0)) AS max_state_gas
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction_gas" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY block_number
    ),
    blocks AS (
        SELECT
            block_number,
            block_date_time,
            gas_limit,
            gas_used
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    b.block_number AS block_number,
    b.block_date_time AS block_date_time,
    b.gas_limit AS gas_limit,
    b.gas_used AS gas_used,
    d.transaction_count AS transaction_count,
    d.split_transaction_count AS split_transaction_count,
    d.execution_gas_sum AS execution_gas_used,
    d.state_gas_sum AS state_gas_used,
    d.execution_gas_refund_sum AS execution_gas_refund,
    d.receipt_gas_sum AS receipt_gas_used,
    d.max_state_gas AS max_transaction_state_gas_used,
    multiIf(d.split_transaction_count = 0, 'none', d.state_gas_sum > d.execution_gas_sum, 'state', 'execution') AS bottleneck,
    d.split_transaction_count > 0 AND d.split_transaction_count = d.transaction_count AS split_complete,
    split_complete AND b.gas_used = greatest(d.execution_gas_sum, d.state_gas_sum) AS header_reconciles,
    round(d.execution_gas_sum / (b.gas_limit / 2), 6) AS execution_target_utilisation,
    round(d.state_gas_sum / (b.gas_limit / 2), 6) AS state_target_utilisation,
    intDiv(d.state_gas_sum, 1530) AS state_bytes
FROM blocks AS b
GLOBAL INNER JOIN transaction_dimensions AS d ON d.block_number = b.block_number
WHERE b.gas_limit > 0
SETTINGS parallel_distributed_insert_select = 0
