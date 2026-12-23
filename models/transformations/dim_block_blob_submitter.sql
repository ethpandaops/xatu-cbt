---
table: dim_block_blob_submitter
type: scheduled
schedule: "@every 5s"
tags:
  - blob_submitter
  - transaction
dependencies:
  - "{{external}}.blob_submitter"
  - "{{external}}.canonical_execution_block"
  - "{{external}}.canonical_execution_transaction"
---
-- One row per blob transaction, with the name of the address that sent it. Failed blob transactions are kept:
-- their blobs are in the block like any other.
--
-- Each run continues after the highest block already written, and Cannon writes blocks out of order, so a run
-- writes a block only once it and every block before it in the run are complete: their transactions carry as many
-- blobs as the header's blob gas pays for, at 131072 gas per blob. The run stops before the first block that is
-- not, and the next run starts there. The transactions are read once, so the check and the rows written see the
-- same data even when a replica of the raw cluster has not caught up with Cannon's latest insert.
--
-- Cannon did not record blob hashes for older blocks on every network, so an empty table starts at the first
-- block whose transactions have them.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
    (SELECT max(block_number) FROM `{{ .self.database }}`.`{{ .self.table }}`) AS latest_block_number,

    -- The latest_block_number condition is constant, so ClickHouse reads nothing here once the table has rows.
    (
        SELECT minOrNull(block_number)
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
            AND latest_block_number = 0
            AND transaction_type = 3
            AND notEmpty(blob_versioned_hashes)
    ) AS earliest_block_number,

    if(latest_block_number = 0, earliest_block_number, latest_block_number + 1) AS from_block_number,

    (
        SELECT block_number
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
            AND block_number >= from_block_number
            AND blob_gas_used > 0
        ORDER BY block_number
        LIMIT 1
    ) AS next_blob_block_number,

    -- Starting at the next block with blobs crosses any stretch without blobs, however long, but only once every
    -- header before it is in: a header Cannon has not written yet can still have blobs. This read can see headers the
    -- one above did not, so it checks that they have none itself.
    (
        SELECT if(
            uniqExact(block_number) = next_blob_block_number - from_block_number AND countIf(blob_gas_used > 0) = 0,
            next_blob_block_number,
            from_block_number
        )
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
            AND block_number >= from_block_number
            AND block_number < next_blob_block_number
    ) AS start_block_number,

    blocks AS (
        SELECT
            start_block_number + number AS block_number,
            ifNull(h.has_header, 0) = 1 AND ifNull(h.header_blobs, 0) = ifNull(t.transaction_blobs, 0) AS complete,
            t.transactions
        FROM numbers(1000) AS n
        LEFT JOIN (
            SELECT
                block_number,
                1 AS has_header,
                toUInt64(intDiv(ifNull(any(blob_gas_used), 0), 131072)) AS header_blobs
            FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
            WHERE meta_network_name = '{{ .env.NETWORK }}'
                AND block_number BETWEEN start_block_number AND start_block_number + 999
            GROUP BY block_number
        ) AS h ON h.block_number = start_block_number + n.number
        LEFT JOIN (
            SELECT
                block_number,
                toUInt64(sum(length(blob_versioned_hashes))) AS transaction_blobs,
                groupArray((transaction_index, transaction_hash, from_address, blob_versioned_hashes)) AS transactions
            FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
            WHERE meta_network_name = '{{ .env.NETWORK }}'
                AND block_number BETWEEN start_block_number AND start_block_number + 999
                AND transaction_type = 3
            GROUP BY block_number
        ) AS t ON t.block_number = start_block_number + n.number
    )

SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    t.block_number,
    t.tx.2 AS transaction_hash,
    t.tx.1 AS transaction_index,
    t.tx.3 AS address,
    t.tx.4 AS versioned_hashes,
    ifNull(nullIf(bs.name, ''), 'Unknown') AS name
FROM
(
    SELECT block_number, tx
    FROM (
        SELECT
            block_number,
            transactions,
            block_number < minOrNullIf(block_number, NOT complete) OVER () AS before_first_incomplete
        FROM blocks
    )
    ARRAY JOIN transactions AS tx
    WHERE ifNull(before_first_incomplete, true)
) AS t
GLOBAL LEFT JOIN
(
    SELECT address, name
    FROM {{ index .dep "{{external}}" "blob_submitter" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
) AS bs
ON lower(t.tx.3) = lower(bs.address);
