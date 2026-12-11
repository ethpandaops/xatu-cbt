---
table: fct_builder_registry_daily
type: incremental
interval:
  type: slot
  max: 604800
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 5m"
tags:
  - daily
  - builder
  - epbs
  - glamsterdam
  - eip8282
dependencies:
  - "{{external}}.canonical_beacon_state_builder"
  - "{{external}}.canonical_beacon_block_execution_request_builder_deposit"
  - "{{external}}.canonical_beacon_block_execution_request_builder_exit"
  - "{{external}}.canonical_beacon_block_execution_payload_bid"
---
-- Gloas (ePBS): the daily state of the builder registry, the capital builders keep staked against the bids they
-- win, and builders joining and leaving through EIP-8282 execution requests.
--
-- A snapshot is the registry at the start of its epoch, so it counts as the end of the epoch before: a builder
-- deposited in epoch D first appears in the snapshot of D + 1. The registry columns come from the first snapshot
-- after the day, the registry at its end, and new_builder_count counts builders in it whose deposit_epoch falls in
-- the day. Balances and deposit amounts are in Gwei, as the consensus layer keeps them, and
-- won_bid_value is in wei, as fct_block_payload_bid stores bids. Self-builds bid nothing and are left out of the
-- won bids. Deposits include top-ups of existing builders.
--
-- From Gloas a payload's execution requests are applied by the first later block whose bid builds on that payload
-- (parent_block_hash is its block_hash). Requests are counted on the day of that block, and requests in a payload
-- no block built on never applied and are left out. Requests are read from an hour before the day, so ones applied
-- just after midnight are counted.
--
-- The slot range is widened to the whole days it touches, from an epoch before its start, since a snapshot at the
-- range's start closes the day before. The day at the head is rewritten with its later slots and the
-- ReplacingMergeTree keeps the latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND) AS min_day,
            toDate(fromUnixTimestamp({{ .bounds.end }})) AS max_day
    ),
    snapshots AS (
        SELECT
            toDate(epoch_start_date_time - INTERVAL 384 SECOND) AS day_start_date,
            epoch,
            builder_index,
            status,
            balance,
            toDate(epoch_start_date_time - toIntervalSecond((toInt64(epoch) - toInt64(deposit_epoch)) * 384)) AS deposit_date
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_builder" "helpers" "from" }} FINAL
        WHERE epoch_start_date_time >= toDateTime((SELECT min_day FROM day_bounds)) + INTERVAL 384 SECOND
            AND epoch_start_date_time < toDateTime((SELECT max_day FROM day_bounds)) + INTERVAL 1 DAY + INTERVAL 384 SECOND
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    last_snapshot AS (
        SELECT
            day_start_date,
            max(epoch) AS snapshot_epoch
        FROM snapshots
        GROUP BY day_start_date
    ),
    registry AS (
        SELECT
            s.day_start_date AS day_start_date,
            l.snapshot_epoch AS snapshot_epoch,
            toUInt32(count()) AS builder_count,
            toUInt32(countIf(s.status = 'active')) AS active_builder_count,
            toUInt32(countIf(s.deposit_date = s.day_start_date)) AS new_builder_count,
            sum(s.balance) AS total_balance,
            sumIf(s.balance, s.status = 'active') AS active_balance
        FROM snapshots AS s
        INNER JOIN last_snapshot AS l ON l.day_start_date = s.day_start_date AND l.snapshot_epoch = s.epoch
        GROUP BY day_start_date, snapshot_epoch
    ),
    applying_bids AS (
        SELECT
            parent_block_hash,
            min(slot_start_date_time) AS applied_slot_start_date_time
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= toDateTime((SELECT min_day FROM day_bounds)) - INTERVAL 1 HOUR
            AND slot_start_date_time < toDateTime((SELECT max_day FROM day_bounds)) + INTERVAL 1 DAY
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY parent_block_hash
    ),
    deposits AS (
        SELECT
            toDate(a.applied_slot_start_date_time) AS day_start_date,
            toUInt32(count()) AS deposit_count,
            sum(r.amount) AS deposit_amount
        FROM (
            SELECT block_hash, position_in_block, any(amount) AS amount
            FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_request_builder_deposit" "helpers" "from" }} FINAL
            WHERE slot_start_date_time >= toDateTime((SELECT min_day FROM day_bounds)) - INTERVAL 1 HOUR
                AND slot_start_date_time < toDateTime((SELECT max_day FROM day_bounds)) + INTERVAL 1 DAY
                AND meta_network_name = '{{ .env.NETWORK }}'
            GROUP BY block_hash, position_in_block
        ) AS r
        INNER JOIN applying_bids AS a ON a.parent_block_hash = r.block_hash
        GROUP BY day_start_date
    ),
    exits AS (
        SELECT
            toDate(a.applied_slot_start_date_time) AS day_start_date,
            toUInt32(count()) AS exit_request_count
        FROM (
            SELECT DISTINCT block_hash, position_in_block
            FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_request_builder_exit" "helpers" "from" }} FINAL
            WHERE slot_start_date_time >= toDateTime((SELECT min_day FROM day_bounds)) - INTERVAL 1 HOUR
                AND slot_start_date_time < toDateTime((SELECT max_day FROM day_bounds)) + INTERVAL 1 DAY
                AND meta_network_name = '{{ .env.NETWORK }}'
        ) AS r
        INNER JOIN applying_bids AS a ON a.parent_block_hash = r.block_hash
        GROUP BY day_start_date
    ),
    bids AS (
        SELECT
            toDate(slot_start_date_time) AS day_start_date,
            toUInt32(count()) AS blocks_won,
            toUInt32(uniqExact(builder_index)) AS winning_builder_count,
            sum(toUInt128(value) * 1000000000) AS won_bid_value
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= toDateTime((SELECT min_day FROM day_bounds))
            AND slot_start_date_time < toDateTime((SELECT max_day FROM day_bounds)) + INTERVAL 1 DAY
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND builder_index IS NOT NULL
        GROUP BY day_start_date
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    r.day_start_date AS day_start_date,
    r.snapshot_epoch AS snapshot_epoch,
    r.builder_count AS builder_count,
    r.active_builder_count AS active_builder_count,
    r.new_builder_count AS new_builder_count,
    r.total_balance AS total_balance,
    r.active_balance AS active_balance,
    d.deposit_count AS deposit_count,
    toUInt64(d.deposit_amount) AS deposit_amount,
    e.exit_request_count AS exit_request_count,
    b.blocks_won AS blocks_won,
    b.winning_builder_count AS winning_builder_count,
    b.won_bid_value AS won_bid_value
FROM registry AS r
LEFT JOIN deposits AS d ON d.day_start_date = r.day_start_date
LEFT JOIN exits AS e ON e.day_start_date = r.day_start_date
LEFT JOIN bids AS b ON b.day_start_date = r.day_start_date
SETTINGS parallel_distributed_insert_select = 0
