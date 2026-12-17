---
table: fct_execution_block
type: incremental
interval:
  type: block
  max: 8
# CBT starts a head-first model with no coverage one interval below its dependencies' max, which here is the chain
# head, where the guard below always waits, so the first range never lands and the start moves with the head. Tail
# fill starts at the first head block, which Cannon already has, and fills forward to Cannon from there.
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5s"
  backfill: "@every 1m"
tags:
  - execution
  - block
  - canonical
dependencies:
  - "{{transformation}}.fct_execution_block_head"
  # canonical_execution_block's external lags 64 blocks, which would hold status back about 13 more minutes. In a
  # group with the raw head table, the range follows the head model, and the first statement below waits for Cannon
  # instead. Head blocks are read raw so a row that lands after fct_execution_block_head passed its height still gets
  # its status.
  - - "{{external}}.canonical_execution_block"
    - "{{external}}.head_execution_block"
---
-- A head block is orphaned when the finalized chain has another block at its height, so every height of the range
-- needs its canonical row first. CBT never goes back to a range it has processed, so this fails the task, and CBT
-- retries it, until Cannon has written every block of the range. A gap in canonical_execution_block stalls the model
-- rather than letting its heights through without status.
SELECT throwIf(
    (
        SELECT uniqExact(block_number)
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
            AND block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    ) < {{ .bounds.end }} - {{ .bounds.start }} + 1,
    'canonical_execution_block does not have every block of this range yet, waiting for it'
);

INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
canonical AS (
    SELECT
        block_number,
        block_hash,
        toDateTime(any(block_date_time)) AS block_date_time,
        ifNull(any(parent_hash), '') AS parent_hash,
        any(author) AS author,
        any(gas_used) AS gas_used,
        any(gas_limit) AS gas_limit,
        any(base_fee_per_gas) AS base_fee_per_gas
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    GROUP BY block_number, block_hash
),
head AS (
    SELECT
        block_number,
        block_hash,
        toDateTime(any(block_date_time)) AS block_date_time,
        any(parent_hash) AS parent_hash,
        any(author) AS author,
        any(gas_used) AS gas_used,
        any(gas_limit) AS gas_limit,
        any(base_fee_per_gas) AS base_fee_per_gas,
        toUInt8(uniqExact(meta_client_name)) AS collector_count
    FROM {{ index .dep "{{external}}" "head_execution_block" "helpers" "from" }}
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    GROUP BY block_number, block_hash
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    *
FROM (
    SELECT
        c.block_date_time AS block_date_time,
        c.block_number AS block_number,
        c.block_hash AS block_hash,
        c.parent_hash AS parent_hash,
        c.author AS author,
        c.gas_used AS gas_used,
        c.gas_limit AS gas_limit,
        c.base_fee_per_gas AS base_fee_per_gas,
        'canonical' AS `status`,
        h.collector_count AS collector_count
    FROM canonical c
    GLOBAL LEFT JOIN head h ON c.block_hash = h.block_hash

    UNION ALL

    SELECT
        h.block_date_time AS block_date_time,
        h.block_number AS block_number,
        h.block_hash AS block_hash,
        h.parent_hash AS parent_hash,
        h.author AS author,
        h.gas_used AS gas_used,
        h.gas_limit AS gas_limit,
        h.base_fee_per_gas AS base_fee_per_gas,
        'orphaned' AS `status`,
        h.collector_count AS collector_count
    FROM head h
    GLOBAL LEFT ANTI JOIN canonical c ON h.block_hash = c.block_hash
)
