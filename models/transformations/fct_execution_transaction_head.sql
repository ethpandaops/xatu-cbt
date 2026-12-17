---
table: fct_execution_transaction_head
type: incremental
interval:
  type: block
  max: 1000
schedules:
  forwardfill: "@every 5s"
  backfill: "@every 30s"
tags:
  - execution
  - transaction
  - head
dependencies:
  - "{{external}}.head_execution_transaction"
  - "{{external}}.head_execution_receipt"
---
-- One row per transaction in each execution block hash seen at head. A transaction in two competing blocks has a
-- row for each, with that block's receipt. Its outcome is null when no collector's node served the block's receipts.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH receipts AS (
    SELECT
        block_hash,
        transaction_hash,
        any(status) AS success,
        toNullable(any(gas_used)) AS gas_used,
        any(effective_gas_price) AS effective_gas_price,
        any(contract_address) AS contract_address
    FROM {{ index .dep "{{external}}" "head_execution_receipt" "helpers" "from" }}
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    GROUP BY block_hash, transaction_hash
),
transactions AS (
    SELECT
        block_number,
        block_hash,
        transaction_hash,
        toDateTime(any(block_date_time)) AS block_date_time,
        toUInt32(any(transaction_index)) AS transaction_index,
        any(nonce) AS nonce,
        any(from_address) AS from_address,
        any(to_address) AS to_address,
        any(value) AS value,
        any(gas_limit) AS gas_limit,
        any(gas_price) AS gas_price,
        any(transaction_type) AS transaction_type,
        any(n_input_bytes) AS n_input_bytes,
        toUInt32(length(any(blob_versioned_hashes))) AS blob_count
    FROM {{ index .dep "{{external}}" "head_execution_transaction" "helpers" "from" }}
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    GROUP BY block_number, block_hash, transaction_hash
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    t.block_date_time AS block_date_time,
    t.block_number AS block_number,
    t.block_hash AS block_hash,
    t.transaction_index AS transaction_index,
    t.transaction_hash AS transaction_hash,
    t.nonce AS nonce,
    t.from_address AS from_address,
    t.to_address AS to_address,
    t.value AS value,
    t.gas_limit AS gas_limit,
    t.gas_price AS gas_price,
    t.transaction_type AS transaction_type,
    t.n_input_bytes AS n_input_bytes,
    t.blob_count AS blob_count,
    r.success AS success,
    r.gas_used AS gas_used,
    r.effective_gas_price AS effective_gas_price,
    r.contract_address AS contract_address
FROM transactions t
GLOBAL LEFT JOIN receipts r
    ON t.block_hash = r.block_hash
    AND t.transaction_hash = r.transaction_hash
