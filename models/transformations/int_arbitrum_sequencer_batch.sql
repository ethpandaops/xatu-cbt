---
table: int_arbitrum_sequencer_batch
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - bridge
  - arbitrum
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per batch a SequencerInbox in dim_bridge_contract accepted, from
--   SequencerBatchDelivered(uint256 indexed batchSequenceNumber, bytes32 indexed beforeAcc, bytes32 indexed afterAcc, bytes32 delayedAcc, uint256 afterDelayedMessagesRead, (uint64 minTimestamp, uint64 maxTimestamp, uint64 minBlockNumber, uint64 maxBlockNumber) timeBounds, uint8 dataLocation)
-- afterDelayedMessagesRead tells fct_arbitrum_message which batch first read
-- each delayed message. forceInclusion posts a batch with data location no_data.
-- dim_bridge_contract is scheduled, so CBT does not wait for it before running
-- this model. On mainnet, until its first run has written the Arbitrum rows, the
-- query fails and CBT retries the interval, instead of recording it done with
-- nothing in it. The registry lists mainnet contracts only, so other networks
-- run and write nothing.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
contracts AS (
    SELECT chain, address, start_block, ifNull(end_block, toUInt32(4294967295)) AS end_block
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE protocol = 'arbitrum' AND role = 'sequencer_inbox'
        AND (
            SELECT throwIf(count() = 0 AND '{{ .env.NETWORK }}' = 'mainnet', 'dim_bridge_contract has no Arbitrum rows yet')
            FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
            WHERE protocol = 'arbitrum'
        ) = 0
),
logs AS (
    SELECT block_number, transaction_index, transaction_hash, log_index, address, topic1, topic2, topic3, assumeNotNull(data) AS data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 = '0x7394f4a19a13c7b92b5bb71033245305946ef78452f7b4986ac1390b5df4ebd7'
        AND address GLOBAL IN (SELECT address FROM contracts)
        AND topic1 IS NOT NULL
        AND topic2 IS NOT NULL
        AND topic3 IS NOT NULL
        AND length(data) = 2 + 64 * 7
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM logs)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    c.chain AS chain,
    reinterpretAsUInt64(reverse(unhex(substring(assumeNotNull(l.topic1), 51, 16)))) AS batch_sequence_number,
    toUInt32(l.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(l.transaction_index) AS transaction_index,
    l.transaction_hash AS transaction_hash,
    l.log_index AS log_index,
    l.address AS sequencer_inbox,
    CAST(lower(assumeNotNull(l.topic2)) AS FixedString(66)) AS before_acc,
    CAST(lower(assumeNotNull(l.topic3)) AS FixedString(66)) AS after_acc,
    CAST(concat('0x', substring(l.data, 3, 64)) AS FixedString(66)) AS delayed_acc,
    reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 + 48, 16)))) AS after_delayed_messages_read,
    reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 2 + 48, 16)))) AS min_timestamp,
    reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 3 + 48, 16)))) AS max_timestamp,
    reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 4 + 48, 16)))) AS min_block_number,
    reinterpretAsUInt64(reverse(unhex(substring(l.data, 3 + 64 * 5 + 48, 16)))) AS max_block_number,
    multiIf(
        substring(l.data, 3 + 64 * 6 + 62, 2) = '00', 'tx_input',
        substring(l.data, 3 + 64 * 6 + 62, 2) = '01', 'separate_batch_event',
        substring(l.data, 3 + 64 * 6 + 62, 2) = '02', 'no_data',
        substring(l.data, 3 + 64 * 6 + 62, 2) = '03', 'blob',
        'unknown'
    ) AS data_location
FROM logs AS l
GLOBAL INNER JOIN contracts AS c ON l.address = c.address
GLOBAL INNER JOIN blocks AS b ON l.block_number = b.block_number
WHERE l.block_number BETWEEN c.start_block AND c.end_block
