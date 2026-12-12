---
table: fct_contract_deployment_size_daily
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
  - contract
  - glamsterdam
  - eip7954
dependencies:
  - "{{external}}.canonical_execution_contracts"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily contract deployments by size. Glamsterdam's EIP-7954 raises the code limit from 24,576 to 65,536 bytes and
-- the initcode limit from 49,152 to 131,072 bytes, so above_24kib_count and above_48kib_initcode_count stay at zero
-- before a network forks and show who uses the new room after it. Under EIP-8037 each deployed code byte also
-- costs 1,530 state gas.
--
-- factory_deployment_count counts contracts created by another contract (CREATE or CREATE2 inside a call).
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
    days AS (
        SELECT
            block_number,
            toDate(block_date_time) AS day_start_date
        FROM {{ index .dep "{{transformation}}" "int_execution_block_by_date" "helpers" "from" }} FINAL
        WHERE block_date_time >= (SELECT min_day FROM day_bounds)
            AND block_date_time < (SELECT max_day FROM day_bounds) + INTERVAL 1 DAY
    ),
    contracts AS (
        SELECT
            block_number,
            contract_address,
            n_code_bytes,
            n_init_code_bytes,
            lower(deployer) != lower(factory) AS from_factory
        FROM {{ index .dep "{{external}}" "canonical_execution_contracts" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day_start_date AS day_start_date,
    toUInt32(count()) AS deployment_count,
    toUInt32(countIf(c.from_factory)) AS factory_deployment_count,
    toUInt32(countIf(c.n_code_bytes > 24576)) AS above_24kib_count,
    toUInt32(countIf(c.n_init_code_bytes > 49152)) AS above_48kib_initcode_count,
    sum(c.n_code_bytes) AS code_bytes,
    toUInt64(round(quantile(0.50)(c.n_code_bytes))) AS p50_code_bytes,
    toUInt64(round(quantile(0.95)(c.n_code_bytes))) AS p95_code_bytes,
    max(c.n_code_bytes) AS max_code_bytes,
    max(c.n_init_code_bytes) AS max_init_code_bytes
FROM contracts AS c
GLOBAL INNER JOIN days AS d ON d.block_number = c.block_number
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
