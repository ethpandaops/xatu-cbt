---
table: fct_arbitrum_message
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
  - "{{transformation}}.int_arbitrum_delayed_message"
  - "{{transformation}}.int_arbitrum_sequencer_batch"
---
-- One row per delayed inbox message with the first sequencer batch that read it.
-- A batch has read every message below its afterDelayedMessagesRead, so the first
-- batch to read a message is the earliest one whose count is above the message
-- index. A message waits for its batch, so each run rewrites the messages queued
-- in its blocks, and the messages already in this table that a batch in its
-- blocks may read first: those below the batches' highest count with no batch
-- yet, or with a batch later than the run's first. Both use all batches loaded
-- so far, so whichever run comes last writes the right batch, in any fill order.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
batches_in_range AS (
    SELECT
        chain,
        min(batch_sequence_number) AS first_batch,
        max(after_delayed_messages_read) AS read_count
    FROM {{ index .dep "{{transformation}}" "int_arbitrum_sequencer_batch" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    GROUP BY chain
),
waiting AS (
    SELECT f.chain AS chain, f.message_index AS message_index
    FROM `{{ .self.database }}`.`{{ .self.table }}` AS f FINAL
    GLOBAL INNER JOIN batches_in_range AS r ON r.chain = f.chain
    WHERE f.message_index < r.read_count
        AND (f.included_batch_sequence_number IS NULL OR f.included_batch_sequence_number > r.first_batch)
),
messages AS (
    SELECT *
    FROM {{ index .dep "{{transformation}}" "int_arbitrum_delayed_message" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        OR (chain, message_index) GLOBAL IN (SELECT chain, message_index FROM waiting)
),
first_reads AS (
    SELECT
        chain,
        after_delayed_messages_read,
        min(batch_sequence_number) AS first_batch_sequence_number,
        argMin(block_number, batch_sequence_number) AS batch_block_number,
        argMin(block_date_time, batch_sequence_number) AS batch_date_time,
        argMin(data_location, batch_sequence_number) AS batch_data_location
    FROM {{ index .dep "{{transformation}}" "int_arbitrum_sequencer_batch" "helpers" "from" }} FINAL
    WHERE after_delayed_messages_read > (SELECT min(message_index) FROM messages)
        AND block_number >= (SELECT min(block_number) FROM messages)
    GROUP BY chain, after_delayed_messages_read
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    m.chain AS chain,
    m.message_index AS message_index,
    m.block_number AS block_number,
    m.block_date_time AS block_date_time,
    m.transaction_hash AS transaction_hash,
    m.log_index AS log_index,
    m.bridge AS bridge,
    m.inbox AS inbox,
    m.inbox_registered AS inbox_registered,
    m.kind_name AS kind_name,
    m.l1_sender AS l1_sender,
    m.eth_value AS eth_value,
    m.l2_to AS l2_to,
    m.gateway AS gateway,
    m.gateway_registered AS gateway_registered,
    m.token_address AS token_address,
    m.token_amount AS token_amount,
    m.data_hash_matches AS data_hash_matches,
    b.first_batch_sequence_number AS included_batch_sequence_number,
    b.batch_block_number AS included_block_number,
    b.batch_date_time AS included_date_time,
    if(b.batch_date_time IS NULL, NULL, toUInt32(greatest(dateDiff('second', m.block_date_time, assumeNotNull(b.batch_date_time)), 0))) AS inclusion_delay_seconds,
    if(b.batch_data_location IS NULL, NULL, b.batch_data_location = 'no_data') AS force_included
FROM messages AS m
GLOBAL ASOF LEFT JOIN first_reads AS b
    ON b.chain = m.chain AND m.message_index < b.after_delayed_messages_read
SETTINGS join_use_nulls = 1
