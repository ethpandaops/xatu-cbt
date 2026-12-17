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
-- not, and the next run starts there.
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
    -- header before it is in: a header Cannon has not written yet can still have blobs.
    (
        SELECT if(uniqExact(block_number) = next_blob_block_number - from_block_number, next_blob_block_number, from_block_number)
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
            AND block_number >= from_block_number
            AND block_number < next_blob_block_number
    ) AS start_block_number,

    transactions AS (
        SELECT
            block_number,
            transaction_index,
            transaction_hash,
            from_address,
            blob_versioned_hashes
        FROM {{ index .dep "{{external}}" "canonical_execution_transaction" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
            AND block_number BETWEEN start_block_number AND start_block_number + 999
            AND transaction_type = 3
    ),

    (
        SELECT minOrNull(block_number)
        FROM (SELECT start_block_number + number AS block_number FROM numbers(1000))
        WHERE block_number NOT IN (
            SELECT block_number
            FROM (
                SELECT
                    block_number,
                    toUInt64(intDiv(ifNull(any(blob_gas_used), 0), 131072)) AS header_blobs,
                    toUInt64(0) AS transaction_blobs
                FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
                WHERE meta_network_name = '{{ .env.NETWORK }}'
                    AND block_number BETWEEN start_block_number AND start_block_number + 999
                GROUP BY block_number

                UNION ALL

                SELECT
                    block_number,
                    toUInt64(0) AS header_blobs,
                    toUInt64(length(blob_versioned_hashes)) AS transaction_blobs
                FROM transactions
            )
            GROUP BY block_number
            HAVING sum(header_blobs) = sum(transaction_blobs)
        )
    ) AS first_incomplete_block_number

SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    t.block_number,
    t.transaction_hash,
    t.transaction_index,
    t.from_address AS address,
    t.blob_versioned_hashes AS versioned_hashes,
    ifNull(nullIf(bs.name, ''), 'Unknown') AS name
FROM transactions AS t
GLOBAL LEFT JOIN
(
    SELECT address, name
    FROM {{ index .dep "{{external}}" "blob_submitter" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
) AS bs
ON lower(t.from_address) = lower(bs.address)
WHERE t.block_number < ifNull(first_incomplete_block_number, start_block_number + 1000);
