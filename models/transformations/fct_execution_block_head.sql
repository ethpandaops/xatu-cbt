---
table: fct_execution_block_head
type: incremental
interval:
  type: block
  max: 1000
schedules:
  forwardfill: "@every 5s"
  backfill: "@every 30s"
tags:
  - execution
  - block
  - head
dependencies:
  - "{{external}}.head_execution_block"
---
-- One row per execution block hash seen at head, so a contested height has one row per competing block. Header
-- fields depend only on the hash, so any collector's copy will do.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDateTime(any(block_date_time)) AS block_date_time,
    block_number,
    block_hash,
    any(parent_hash) AS parent_hash,
    any(author) AS author,
    any(gas_used) AS gas_used,
    any(gas_limit) AS gas_limit,
    any(base_fee_per_gas) AS base_fee_per_gas,
    any(blob_gas_used) AS blob_gas_used,
    any(excess_blob_gas) AS excess_blob_gas,
    any(transaction_count) AS transaction_count,
    -- Null only when no collector's node served the block's receipts.
    max(log_count) AS log_count,
    toUInt8(uniqExact(meta_client_name)) AS collector_count
FROM {{ index .dep "{{external}}" "head_execution_block" "helpers" "from" }}
WHERE meta_network_name = '{{ .env.NETWORK }}'
    AND block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
GROUP BY block_number, block_hash
