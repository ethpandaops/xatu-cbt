---
table: int_block_access_list_parallelism
type: incremental
interval:
  type: block
  max: 1000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10s"
  backfill: "@every 30s"
tags:
  - execution
  - block_access_list
  - glamsterdam
  - eip7928
dependencies:
  - "{{external}}.canonical_execution_bal_accounts"
  - "{{external}}.canonical_execution_bal_storage_changes"
  - "{{external}}.canonical_execution_bal_storage_reads"
  - "{{external}}.canonical_execution_bal_balance_changes"
  - "{{external}}.canonical_execution_bal_nonce_changes"
  - "{{external}}.canonical_execution_bal_code_changes"
  - "{{external}}.canonical_execution_block"
  - "{{external}}.canonical_execution_transaction"
---
-- One row per block with what its EIP-7928 block access list says about parallel execution.
--
-- bal_items is the quantity EIP-7928 caps at gas_limit / 2000: distinct addresses plus distinct storage keys,
-- written or only read.
--
-- A transaction is dependent when it writes a key (a storage slot, or an account's balance, nonce or code)
-- that an earlier transaction of the block also wrote. The block's coinbase is left out, because every
-- transaction credits it and parallel clients settle fees after the block. Storage reads are not attributed
-- to a transaction in a BAL, so a write after a read cannot be seen and independent_transaction_share is an
-- upper bound. The post-transaction values a BAL carries let a client execute dependent transactions in
-- parallel anyway, so the bound that holds for every client is critical_path_share: the largest transaction's
-- share of the block's gas, which caps the speedup at 1 / critical_path_share however many cores run it.
--
-- block_access_index is the transaction index + 1, with 0 for the system calls before the transactions and
-- n + 1 for those after them, so only 1 to n are transactions.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    (s) -> leftPad(lower(replaceRegexpOne(s, '^0x', '')), 64, '0') AS normalise_slot,
    blocks AS (
        SELECT
            block_number,
            block_date_time,
            gas_limit,
            gas_used,
            lower(author) AS coinbase
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    transactions AS (
        SELECT
            block_number,
            toUInt32(count()) AS transaction_count,
            max(gas_used) AS max_transaction_gas_used,
            sum(gas_used) AS transaction_gas_used
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY block_number
    ),
    accounts AS (
        SELECT
            block_number,
            toUInt32(count()) AS account_count
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_accounts" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY block_number
    ),
    storage_changes AS (
        SELECT
            block_number,
            block_access_index,
            lower(address) AS address,
            normalise_slot(slot) AS slot
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_storage_changes" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    storage_reads AS (
        SELECT
            block_number,
            toUInt32(count()) AS storage_read_count
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_storage_reads" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY block_number
    ),
    balance_changes AS (
        SELECT block_number, block_access_index, lower(address) AS address
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_balance_changes" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    nonce_changes AS (
        SELECT block_number, block_access_index, lower(address) AS address
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_nonce_changes" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    code_changes AS (
        SELECT block_number, block_access_index, lower(address) AS address
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_code_changes" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    change_counts AS (
        SELECT
            block_number,
            toUInt32(countIf(kind = 'storage')) AS storage_change_count,
            toUInt32(uniqExactIf(write_key, kind = 'storage')) AS storage_slot_changed_count,
            toUInt32(countIf(kind = 'balance')) AS balance_change_count,
            toUInt32(countIf(kind = 'nonce')) AS nonce_change_count,
            toUInt32(countIf(kind = 'code')) AS code_change_count
        FROM (
            SELECT block_number, 'storage' AS kind, concat(address, ':', slot) AS write_key FROM storage_changes
            UNION ALL
            SELECT block_number, 'balance' AS kind, address AS write_key FROM balance_changes
            UNION ALL
            SELECT block_number, 'nonce' AS kind, address AS write_key FROM nonce_changes
            UNION ALL
            SELECT block_number, 'code' AS kind, address AS write_key FROM code_changes
        )
        GROUP BY block_number
    ),
    transaction_writes AS (
        SELECT w.block_number AS block_number, w.block_access_index AS block_access_index, w.write_key AS write_key
        FROM (
            SELECT block_number, block_access_index, concat('storage:', address, ':', slot) AS write_key, address FROM storage_changes
            UNION ALL
            SELECT block_number, block_access_index, concat('balance:', address) AS write_key, address FROM balance_changes
            UNION ALL
            SELECT block_number, block_access_index, concat('nonce:', address) AS write_key, address FROM nonce_changes
            UNION ALL
            SELECT block_number, block_access_index, concat('code:', address) AS write_key, address FROM code_changes
        ) AS w
        GLOBAL INNER JOIN blocks AS b ON b.block_number = w.block_number
        GLOBAL INNER JOIN transactions AS t ON t.block_number = w.block_number
        WHERE w.block_access_index BETWEEN 1 AND t.transaction_count
            AND NOT (startsWith(w.write_key, 'balance:') AND w.address = b.coinbase)
    ),
    conflicts AS (
        SELECT
            block_number,
            toUInt32(uniqExactIf(block_access_index, block_access_index > first_writer)) AS dependent_transaction_count,
            toUInt32(max(writer_count)) AS hottest_key_writer_count
        FROM (
            SELECT
                block_number,
                block_access_index,
                min(block_access_index) OVER (PARTITION BY block_number, write_key) AS first_writer,
                count() OVER (PARTITION BY block_number, write_key) AS writer_count
            FROM transaction_writes
        )
        GROUP BY block_number
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    b.block_number AS block_number,
    b.block_date_time AS block_date_time,
    b.gas_limit AS gas_limit,
    b.gas_used AS gas_used,
    t.transaction_count AS transaction_count,
    a.account_count AS account_count,
    c.storage_slot_changed_count AS storage_slot_changed_count,
    ifNull(r.storage_read_count, 0) AS storage_read_count,
    c.storage_change_count AS storage_change_count,
    c.balance_change_count AS balance_change_count,
    c.nonce_change_count AS nonce_change_count,
    c.code_change_count AS code_change_count,
    a.account_count + c.storage_slot_changed_count + ifNull(r.storage_read_count, 0) AS bal_items,
    intDiv(b.gas_limit, 2000) AS bal_item_limit,
    round(bal_items / greatest(bal_item_limit, 1), 6) AS bal_item_limit_used,
    ifNull(x.dependent_transaction_count, 0) AS dependent_transaction_count,
    round(1 - ifNull(x.dependent_transaction_count, 0) / greatest(t.transaction_count, 1), 6) AS independent_transaction_share,
    ifNull(x.hottest_key_writer_count, 0) AS hottest_key_writer_count,
    t.max_transaction_gas_used AS max_transaction_gas_used,
    round(t.max_transaction_gas_used / greatest(t.transaction_gas_used, 1), 6) AS critical_path_share
FROM blocks AS b
GLOBAL INNER JOIN accounts AS a ON a.block_number = b.block_number
GLOBAL INNER JOIN change_counts AS c ON c.block_number = b.block_number
GLOBAL INNER JOIN transactions AS t ON t.block_number = b.block_number
GLOBAL LEFT JOIN storage_reads AS r ON r.block_number = b.block_number
GLOBAL LEFT JOIN conflicts AS x ON x.block_number = b.block_number
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
