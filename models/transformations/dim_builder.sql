---
table: dim_builder
type: scheduled
schedule: "@every 1h"
tags:
  - builder
  - epbs
  - glamsterdam
dependencies:
  - "{{external}}.canonical_beacon_state_builder"
  - "{{external}}.canonical_beacon_block_execution_payload_bid"
  - "{{external}}.canonical_execution_block"
---
-- Gloas (ePBS): one row per builder registration, with the operator it belongs to, so builder statistics can be
-- counted by operator instead of by index. Gossip forwards one bid per builder index for each slot and parent, so
-- one operator registers several indices to bid several times a slot.
--
-- Builders sharing an execution address are one operator: the address receives the builder's withdrawals, so no
-- builder can join another operator's group without handing it its stake. Group by execution_address.
--
-- label is the latest extra_data of the canonical blocks the builder won in the 30 days before the newest
-- execution block, with a trailing commit hash such as 'builder.nflaig.eth 07376bd9d00d' removed. Builders set
-- extra_data themselves and can change it, so it names an operator but does not group one. A builder with no
-- labelled block in the window keeps its previous label. operator is the label of the lowest builder index with a
-- label among those sharing the execution address, or the address when none has one.
--
-- Rows come from the latest registry snapshot. The registry reuses the index of an exited builder with no
-- balance, so a reused index gets a new row keyed by its new pubkey, and its earlier row stays. Blocks from before
-- a registration's deposit_epoch belong to the previous builder at that index.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    latest_snapshot AS (
        SELECT max(epoch_start_date_time) AS epoch_start_date_time
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_builder" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
    ),
    registry AS (
        SELECT
            builder_index,
            toString(pubkey) AS pubkey,
            lower(toString(any(execution_address))) AS execution_address,
            any(deposit_epoch) AS deposit_epoch
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_builder" "helpers" "from" }} FINAL
        WHERE epoch_start_date_time = (SELECT epoch_start_date_time FROM latest_snapshot)
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY builder_index, pubkey
    ),
    head AS (
        SELECT max(block_number) AS block_number
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
    ),
    blocks AS (
        SELECT
            block_hash,
            block_date_time,
            trimBoth(replaceRegexpOne(ifNull(extra_data_string, ''), '[[:space:]]+[0-9a-f]{7,40}$', '')) AS label
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number > (SELECT block_number FROM head) - 216000
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    bids AS (
        SELECT
            builder_index,
            epoch,
            slot,
            block_hash
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT toDateTime(min(block_date_time)) FROM blocks)
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND builder_index IS NOT NULL
    ),
    labels AS (
        SELECT
            r.builder_index AS builder_index,
            r.pubkey AS pubkey,
            argMax(bl.label, b.slot) AS label
        FROM bids AS b
        INNER JOIN blocks AS bl ON bl.block_hash = b.block_hash
        INNER JOIN registry AS r ON r.builder_index = b.builder_index
        WHERE bl.label != ''
            AND b.epoch >= r.deposit_epoch
        GROUP BY builder_index, pubkey
    ),
    previous AS (
        SELECT builder_index, pubkey, label
        FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    ),
    builders AS (
        SELECT
            r.builder_index AS builder_index,
            r.pubkey AS pubkey,
            r.execution_address AS execution_address,
            r.deposit_epoch AS deposit_epoch,
            if(l.label != '', l.label, p.label) AS label
        FROM registry AS r
        LEFT JOIN labels AS l ON l.builder_index = r.builder_index AND l.pubkey = r.pubkey
        LEFT JOIN previous AS p ON p.builder_index = r.builder_index AND p.pubkey = r.pubkey
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    builder_index,
    pubkey,
    execution_address,
    deposit_epoch,
    label,
    if(operator_label != '', operator_label, execution_address) AS operator
FROM (
    SELECT
        *,
        argMinIf(label, builder_index, label != '') OVER (PARTITION BY execution_address) AS operator_label
    FROM builders
)
SETTINGS parallel_distributed_insert_select = 0
