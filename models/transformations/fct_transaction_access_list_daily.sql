---
table: fct_transaction_access_list_daily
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
  - transaction
  - access_list
  - eip7981
dependencies:
  - "{{external}}.canonical_execution_transaction"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.int_execution_block_by_date"
---
-- Daily EIP-2930 access list use, and what EIP-7981 charges for it.
--
-- EIP-2930 charges 2,400 gas per address and 1,900 per storage key for warming them. EIP-8038 raises that to 2,900
-- and 2,000 from Glamsterdam, whose blocks are the ones with a slot number (EIP-7843). EIP-7981 (Glamsterdam) adds
-- a data charge of 64 gas per byte on top: 1,280 per address (20 bytes) and 2,048 per key (32 bytes).
-- eip7981_data_gas is that charge, whether or not the fork is active, so before a network forks it previews the
-- cost and after it is part of gas_used.
--
-- canonical_execution_transaction carries the access list from xatu v2.2.0, which leaves the address count unset
-- on a legacy transaction, so typed_transaction_count counts the transactions of type 1 and above with a count:
-- the ones that could carry a list. Blocks collected by an older Cannon have none.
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
    transactions AS (
        SELECT
            block_number,
            assumeNotNull(n_access_list_addresses) AS address_count,
            toUInt32(length(access_list_storage_keys)) AS storage_key_count,
            gas_used
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND n_access_list_addresses IS NOT NULL
    ),
    glamsterdam AS (
        SELECT min(block_number) AS first_block, count() > 0 AS forked
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
        WHERE block_number BETWEEN (SELECT min(block_number) FROM days) AND (SELECT max(block_number) FROM days)
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND slot_number IS NOT NULL
    ),
    (SELECT forked FROM glamsterdam) AND t.block_number >= (SELECT first_block FROM glamsterdam) AS is_glamsterdam
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day_start_date AS day_start_date,
    toUInt32(count()) AS typed_transaction_count,
    toUInt32(countIf(t.address_count > 0)) AS access_list_transaction_count,
    sum(t.address_count) AS address_count,
    sum(t.storage_key_count) AS storage_key_count,
    if(access_list_transaction_count = 0, 0, toUInt32(quantileIf(0.50)(t.storage_key_count, t.address_count > 0))) AS p50_storage_key_count,
    if(access_list_transaction_count = 0, 0, toUInt32(quantileIf(0.95)(t.storage_key_count, t.address_count > 0))) AS p95_storage_key_count,
    max(t.storage_key_count) AS max_storage_key_count,
    sum(toUInt64(t.address_count) * if(is_glamsterdam, 2900, 2400)
        + toUInt64(t.storage_key_count) * if(is_glamsterdam, 2000, 1900)) AS eip2930_gas,
    sum(toUInt64(t.address_count) * 1280 + toUInt64(t.storage_key_count) * 2048) AS eip7981_data_gas,
    sumIf(t.gas_used, t.address_count > 0) AS access_list_transaction_gas_used
FROM transactions AS t
GLOBAL INNER JOIN days AS d ON d.block_number = t.block_number
GROUP BY day_start_date
SETTINGS parallel_distributed_insert_select = 0
