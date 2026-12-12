---
table: int_transaction_authorization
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
  - eip7702
dependencies:
  - "{{external}}.canonical_execution_transaction"
---
-- One row per EIP-7702 authorisation signed into a type-4 transaction: the intent to delegate an account's
-- code. Whether the delegation took effect is in int_account_delegation, because a node skips an authorisation
-- with the wrong nonce or chain id without failing the transaction.
--
-- An authorisation to the zero address clears the delegation. Addresses are lower-case hex.
--
-- canonical_execution_transaction carries the authorisation list from xatu v2.2.0, so blocks collected by an
-- older Cannon have no rows here until they are collected again.
--
-- The external model only reports its min and max block, and Cannon can still be writing between them, e.g.
-- while it backfills. CBT never goes back to a processed range, so this first statement fails the task, and
-- CBT retries it, while a block in the range has a hole in its transaction indexes.
SELECT throwIf(
    (
        SELECT count()
        FROM (
            SELECT block_number
            FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
            WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                AND meta_network_name = '{{ .env.NETWORK }}'
            GROUP BY block_number
            HAVING uniqExact(transaction_index) != max(transaction_index) + 1
        )
    ) > 0,
    'canonical_execution_transaction has a hole in this range, waiting for Cannon to write it'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    toUInt32(transaction_index) AS transaction_index,
    transaction_hash,
    toUInt32(authorization.1 - 1) AS authorization_index,
    lower(authorization.2) AS authority,
    lower(authorization.3) AS delegate,
    authorization.4 AS chain_id,
    authorization.5 AS nonce,
    lower(authorization.3) = '0x0000000000000000000000000000000000000000' AS is_clear,
    success AS transaction_success
FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
ARRAY JOIN arrayZip(
    arrayEnumerate(authorization_addresses),
    authorization_authorities,
    arrayMap(a -> toString(a), authorization_addresses),
    authorization_chain_ids,
    authorization_nonces
) AS authorization
WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND meta_network_name = '{{ .env.NETWORK }}'
    AND transaction_type = 4
    AND length(authorization_addresses) > 0
SETTINGS parallel_distributed_insert_select = 0
