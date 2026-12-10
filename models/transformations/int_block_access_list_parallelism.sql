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
  forwardfill: "@every 5m"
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
  - "{{external}}.canonical_execution_transaction_gas"
---
-- One row per block with what its EIP-7928 block access list says about parallel execution.
--
-- bal_items is the quantity EIP-7928 caps at gas_limit / 2000: distinct addresses plus distinct storage keys,
-- written or only read.
--
-- A transaction is dependent when it writes a key (a storage slot, or an account's balance, nonce or code)
-- that an earlier transaction of the block also wrote. The block's coinbase is left out, because every
-- transaction credits it and parallel clients settle fees after the block. Much of that dependence is one
-- sender's own transactions chained by nonce and balance, so cross_sender_dependent_transaction_count also
-- leaves out each transaction's writes to its own sender's nonce and balance, and hottest_storage_key_writer_count
-- looks at storage keys only. Storage reads are not attributed to a transaction in a BAL, so a write after a
-- read cannot be seen and the independent shares are upper bounds. The post-transaction values a BAL carries
-- let a client execute dependent transactions in parallel anyway, so the bound that holds for every client is
-- critical_path_share: the largest transaction's share of the block's execution gas, which caps the speedup at
-- 1 / critical_path_share however many cores run it. It counts the EIP-8037 execution dimension, because state
-- gas prices new state at 1,530 per byte rather than compute (a transaction can be 25% of a block's receipt gas
-- and 4% of its execution gas). Execution gas is counted before refunds, as EIP-7778 counts it. A transaction
-- whose trace reported no split counts its receipt gas, which includes state gas and is after refunds, so a
-- block with such transactions overstates the share. No Sepolia transaction lacks a split.
--
-- block_access_index is the transaction index + 1, with 0 for the system calls before the transactions and
-- n + 1 for those after them, so only 1 to n are transactions. A block with no transactions has a row with
-- zero transactions and shares of 1.
--
-- The external models only report their min and max block, and Cannon can still be writing between them.
-- CBT never goes back to a processed range, so this first statement fails the task, and CBT retries it, while
-- a block from the first one with a BAL in the range onwards has no BAL rows yet (every block past the fork
-- has one, if only for its system calls), or a block that used gas has no transactions or transaction gas yet.
SELECT throwIf(
    (
        SELECT count()
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND block_number >= (
                SELECT min(block_number)
                FROM {{ index .dep "{{external}}" "canonical_execution_bal_accounts" "helpers" "from" }}
                WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                    AND meta_network_name = '{{ .env.NETWORK }}'
            )
            AND (
                block_number GLOBAL NOT IN (
                    SELECT block_number
                    FROM {{ index .dep "{{external}}" "canonical_execution_bal_accounts" "helpers" "from" }}
                    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                        AND meta_network_name = '{{ .env.NETWORK }}'
                )
                OR (gas_used > 0 AND block_number GLOBAL NOT IN (
                    SELECT block_number
                    FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
                    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                        AND meta_network_name = '{{ .env.NETWORK }}'
                ))
                OR (gas_used > 0 AND block_number GLOBAL NOT IN (
                    SELECT block_number
                    FROM {{ index .dep "{{external}}" "canonical_execution_transaction_gas" "helpers" "from" }}
                    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
                        AND meta_network_name = '{{ .env.NETWORK }}'
                ))
            )
    ) > 0,
    'canonical_execution_bal_*, canonical_execution_transaction or canonical_execution_transaction_gas has a hole in this range, waiting for Cannon to write it'
);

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
    senders AS (
        SELECT
            block_number,
            transaction_index + 1 AS block_access_index,
            lower(from_address) AS sender,
            gas_used
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    transaction_gas AS (
        SELECT
            block_number,
            transaction_index + 1 AS block_access_index,
            any(execution_gas_used) AS execution_gas_used
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction_gas" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY block_number, block_access_index
    ),
    transactions AS (
        SELECT
            s.block_number AS block_number,
            toUInt32(count()) AS transaction_count,
            max(ifNull(g.execution_gas_used, s.gas_used)) AS max_transaction_gas_used,
            sum(ifNull(g.execution_gas_used, s.gas_used)) AS transaction_gas_used
        FROM senders AS s
        GLOBAL LEFT JOIN transaction_gas AS g
            ON g.block_number = s.block_number AND g.block_access_index = s.block_access_index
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
    storage_reads AS (
        SELECT
            block_number,
            toUInt32(count()) AS storage_read_count
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_storage_reads" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY block_number
    ),
    writes AS (
        SELECT block_number, block_access_index, 'storage' AS kind, lower(address) AS address, concat(lower(address), ':', normalise_slot(slot)) AS write_key
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_storage_changes" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        UNION ALL
        SELECT block_number, block_access_index, 'balance' AS kind, lower(address) AS address, lower(address) AS write_key
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_balance_changes" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        UNION ALL
        SELECT block_number, block_access_index, 'nonce' AS kind, lower(address) AS address, lower(address) AS write_key
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_nonce_changes" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
        UNION ALL
        SELECT block_number, block_access_index, 'code' AS kind, lower(address) AS address, lower(address) AS write_key
        FROM {{ index .dep "{{external}}" "canonical_execution_bal_code_changes" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    keys AS (
        SELECT
            w.block_number AS block_number,
            w.kind AS kind,
            count() AS change_count,
            groupArrayIf(w.block_access_index,
                w.block_access_index BETWEEN 1 AND t.transaction_count
                AND NOT (w.kind = 'balance' AND w.address = b.coinbase)) AS writers,
            groupArrayIf(w.block_access_index,
                w.block_access_index BETWEEN 1 AND t.transaction_count
                AND NOT (w.kind = 'balance' AND w.address = b.coinbase)
                AND NOT (w.kind IN ('balance', 'nonce') AND w.address = s.sender)) AS cross_sender_writers
        FROM writes AS w
        GLOBAL INNER JOIN blocks AS b ON b.block_number = w.block_number
        GLOBAL LEFT JOIN transactions AS t ON t.block_number = w.block_number
        GLOBAL LEFT JOIN senders AS s ON s.block_number = w.block_number AND s.block_access_index = w.block_access_index
        GROUP BY block_number, kind, cityHash64(w.write_key)
    ),
    change_counts AS (
        SELECT
            block_number,
            toUInt32(sumIf(change_count, kind = 'storage')) AS storage_change_count,
            toUInt32(countIf(kind = 'storage')) AS storage_slot_changed_count,
            toUInt32(sumIf(change_count, kind = 'balance')) AS balance_change_count,
            toUInt32(sumIf(change_count, kind = 'nonce')) AS nonce_change_count,
            toUInt32(sumIf(change_count, kind = 'code')) AS code_change_count,
            toUInt32(length(groupUniqArrayArray(arrayFilter(x -> x > arrayMin(writers), writers)))) AS dependent_transaction_count,
            toUInt32(length(groupUniqArrayArray(arrayFilter(x -> x > arrayMin(cross_sender_writers), cross_sender_writers)))) AS cross_sender_dependent_transaction_count,
            toUInt32(max(length(writers))) AS hottest_key_writer_count,
            toUInt32(maxIf(length(writers), kind = 'storage')) AS hottest_storage_key_writer_count
        FROM keys
        GROUP BY block_number
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    b.block_number AS block_number,
    b.block_date_time AS block_date_time,
    b.gas_limit AS gas_limit,
    b.gas_used AS gas_used,
    ifNull(t.transaction_count, 0) AS transaction_count,
    a.account_count AS account_count,
    ifNull(c.storage_slot_changed_count, 0) AS storage_slot_changed_count,
    ifNull(r.storage_read_count, 0) AS storage_read_count,
    ifNull(c.storage_change_count, 0) AS storage_change_count,
    ifNull(c.balance_change_count, 0) AS balance_change_count,
    ifNull(c.nonce_change_count, 0) AS nonce_change_count,
    ifNull(c.code_change_count, 0) AS code_change_count,
    a.account_count + ifNull(c.storage_slot_changed_count, 0) + ifNull(r.storage_read_count, 0) AS bal_items,
    intDiv(b.gas_limit, 2000) AS bal_item_limit,
    round(bal_items / greatest(bal_item_limit, 1), 6) AS bal_item_limit_used,
    ifNull(c.dependent_transaction_count, 0) AS dependent_transaction_count,
    round(1 - ifNull(c.dependent_transaction_count, 0) / greatest(ifNull(t.transaction_count, 0), 1), 6) AS independent_transaction_share,
    ifNull(c.cross_sender_dependent_transaction_count, 0) AS cross_sender_dependent_transaction_count,
    round(1 - ifNull(c.cross_sender_dependent_transaction_count, 0) / greatest(ifNull(t.transaction_count, 0), 1), 6) AS cross_sender_independent_transaction_share,
    ifNull(c.hottest_key_writer_count, 0) AS hottest_key_writer_count,
    ifNull(c.hottest_storage_key_writer_count, 0) AS hottest_storage_key_writer_count,
    ifNull(t.max_transaction_gas_used, 0) AS max_transaction_gas_used,
    round(ifNull(t.max_transaction_gas_used, 0) / greatest(ifNull(t.transaction_gas_used, 0), 1), 6) AS critical_path_share
FROM blocks AS b
GLOBAL INNER JOIN accounts AS a ON a.block_number = b.block_number
GLOBAL LEFT JOIN change_counts AS c ON c.block_number = b.block_number
GLOBAL LEFT JOIN transactions AS t ON t.block_number = b.block_number
GLOBAL LEFT JOIN storage_reads AS r ON r.block_number = b.block_number
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
