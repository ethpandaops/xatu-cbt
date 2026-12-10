---
table: int_transaction_blob_fee
type: incremental
interval:
  type: block
  max: 10000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10s"
  backfill: "@every 30s"
tags:
  - execution
  - transaction
  - blob
  - fee
dependencies:
  - "{{external}}.canonical_execution_receipt"
  - "{{external}}.canonical_execution_transaction"
  - "{{external}}.canonical_execution_block"
---
-- One row per blob transaction with what its blobs cost: the blob gas price the receipt charged, the cap the
-- sender signed, and the execution fee of the same transaction.
--
-- fee_cap_headroom is max_fee_per_blob_gas / blob_gas_price, how far the price could rise before the
-- transaction stopped being includable.
--
-- blob_fee_below_reserve is the EIP-7918 condition evaluated on this block: BLOB_BASE_COST (2^13) times the
-- execution base fee is above GAS_PER_BLOB (2^17) times the blob base fee. calc_excess_blob_gas evaluates it on
-- the parent, so when it holds here the next block's excess blob gas stops falling, and the blob base fee stops
-- dropping below the reserve price set by the execution base fee.
--
-- The external models only report their min and max block, and Cannon can still be writing between them, e.g.
-- while it backfills. CBT never goes back to a processed range, so this first statement fails the task, and
-- CBT retries it, while a block from the first one with receipts in the range onwards has transactions but no
-- receipts yet.
SELECT throwIf(
    (
        SELECT count()
        FROM (
            SELECT DISTINCT block_number
            FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
            WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
        )
        WHERE block_number >= (
                SELECT min(block_number)
                FROM {{ index .dep "{{external}}" "canonical_execution_receipt" "helpers" "from" }}
                WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                    AND meta_network_name = '{{ .env.NETWORK }}'
            )
            AND block_number GLOBAL NOT IN (
                SELECT block_number
                FROM {{ index .dep "{{external}}" "canonical_execution_receipt" "helpers" "from" }}
                WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                    AND meta_network_name = '{{ .env.NETWORK }}'
            )
    ) > 0,
    'canonical_execution_receipt has a hole in this range, waiting for Cannon to write it'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    receipts AS (
        SELECT
            block_number,
            transaction_hash,
            transaction_index,
            assumeNotNull(blob_gas_used) AS blob_gas_used,
            assumeNotNull(blob_gas_price) AS blob_gas_price,
            gas_used,
            ifNull(effective_gas_price, 0) AS effective_gas_price
        FROM {{ index .dep "{{external}}" "canonical_execution_receipt" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND blob_gas_used > 0
            AND blob_gas_price IS NOT NULL
    ),
    transactions AS (
        SELECT
            block_number,
            transaction_hash,
            from_address,
            ifNull(to_address, '') AS to_address,
            toUInt32(length(blob_versioned_hashes)) AS blob_count,
            max_fee_per_blob_gas
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND transaction_type = 3
    ),
    blocks AS (
        SELECT
            block_number,
            block_date_time,
            base_fee_per_gas
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    r.block_number AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(r.transaction_index) AS transaction_index,
    r.transaction_hash AS transaction_hash,
    t.from_address AS from_address,
    t.to_address AS to_address,
    if(t.blob_count > 0, t.blob_count, toUInt32(intDiv(r.blob_gas_used, 131072))) AS blob_count,
    r.blob_gas_used AS blob_gas_used,
    r.blob_gas_price AS blob_gas_price,
    t.max_fee_per_blob_gas AS max_fee_per_blob_gas,
    if(t.max_fee_per_blob_gas IS NULL, NULL, round(t.max_fee_per_blob_gas / greatest(r.blob_gas_price, 1), 4)) AS fee_cap_headroom,
    toUInt256(r.blob_gas_used) * r.blob_gas_price AS blob_fee,
    toUInt256(r.gas_used) * r.effective_gas_price AS execution_fee,
    b.base_fee_per_gas AS base_fee_per_gas,
    toUInt256(8192) * b.base_fee_per_gas > toUInt256(131072) * r.blob_gas_price AS blob_fee_below_reserve
FROM receipts AS r
GLOBAL INNER JOIN transactions AS t ON t.block_number = r.block_number AND t.transaction_hash = r.transaction_hash
GLOBAL INNER JOIN blocks AS b ON b.block_number = r.block_number
SETTINGS parallel_distributed_insert_select = 0
