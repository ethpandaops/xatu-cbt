---
table: fct_builder_registry_hourly
type: incremental
interval:
  type: slot
  max: 604800
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 5m"
tags:
  - hourly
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
-- Gloas (ePBS): the hourly state of the builder registry, the capital builders keep staked against the bids they
-- win, and builders joining and leaving through EIP-8282 execution requests, counted as in fct_builder_registry_daily.
--
-- A snapshot is the registry at the start of its epoch, so it counts as the end of the epoch before: a builder
-- deposited in epoch D first appears in the snapshot of D + 1. The registry columns come from the first snapshot
-- after the hour, the registry at its end, and new_builder_count counts builders in it whose deposit_epoch starts in
-- the hour. An hour with no snapshot after it has no row. Requests are counted in the hour of the block that applied them, and are read
-- from an hour before the range, so ones applied just after an hour starts are counted.
--
-- The slot range is widened to the whole hours it touches, from an epoch before its start, since a snapshot at the
-- range's start closes the hour before. The hour at the head is rewritten with its later slots and the
-- ReplacingMergeTree keeps the latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    hour_bounds AS (
        SELECT
            toStartOfHour(fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND) AS min_hour,
            toStartOfHour(fromUnixTimestamp({{ .bounds.end }})) AS max_hour
    ),
    snapshots AS (
        SELECT
            toStartOfHour(epoch_start_date_time - INTERVAL 384 SECOND) AS hour_start_date_time,
            epoch,
            builder_index,
            status,
            balance,
            toStartOfHour(epoch_start_date_time - toIntervalSecond((toInt64(epoch) - toInt64(deposit_epoch)) * 384)) AS deposit_hour
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_builder" "helpers" "from" }} FINAL
        WHERE epoch_start_date_time >= (SELECT min_hour FROM hour_bounds) + INTERVAL 384 SECOND
            AND epoch_start_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR + INTERVAL 384 SECOND
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    last_snapshot AS (
        SELECT
            hour_start_date_time,
            max(epoch) AS snapshot_epoch
        FROM snapshots
        GROUP BY hour_start_date_time
    ),
    registry AS (
        SELECT
            s.hour_start_date_time AS hour_start_date_time,
            l.snapshot_epoch AS snapshot_epoch,
            toUInt32(count()) AS builder_count,
            toUInt32(countIf(s.status = 'active')) AS active_builder_count,
            toUInt32(countIf(s.deposit_hour = s.hour_start_date_time)) AS new_builder_count,
            sum(s.balance) AS total_balance,
            sumIf(s.balance, s.status = 'active') AS active_balance
        FROM snapshots AS s
        INNER JOIN last_snapshot AS l ON l.hour_start_date_time = s.hour_start_date_time AND l.snapshot_epoch = s.epoch
        GROUP BY hour_start_date_time, snapshot_epoch
    ),
    applying_bids AS (
        SELECT
            parent_block_hash,
            min(slot_start_date_time) AS applied_slot_start_date_time
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_hour FROM hour_bounds) - INTERVAL 1 HOUR
            AND slot_start_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY parent_block_hash
    ),
    deposits AS (
        SELECT
            toStartOfHour(a.applied_slot_start_date_time) AS hour_start_date_time,
            toUInt32(count()) AS deposit_count,
            sum(r.amount) AS deposit_amount
        FROM (
            SELECT block_hash, position_in_block, any(amount) AS amount
            FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_request_builder_deposit" "helpers" "from" }} FINAL
            WHERE slot_start_date_time >= (SELECT min_hour FROM hour_bounds) - INTERVAL 1 HOUR
                AND slot_start_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
                AND meta_network_name = '{{ .env.NETWORK }}'
            GROUP BY block_hash, position_in_block
        ) AS r
        INNER JOIN applying_bids AS a ON a.parent_block_hash = r.block_hash
        GROUP BY hour_start_date_time
    ),
    exits AS (
        SELECT
            toStartOfHour(a.applied_slot_start_date_time) AS hour_start_date_time,
            toUInt32(count()) AS exit_request_count
        FROM (
            SELECT DISTINCT block_hash, position_in_block
            FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_request_builder_exit" "helpers" "from" }} FINAL
            WHERE slot_start_date_time >= (SELECT min_hour FROM hour_bounds) - INTERVAL 1 HOUR
                AND slot_start_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
                AND meta_network_name = '{{ .env.NETWORK }}'
        ) AS r
        INNER JOIN applying_bids AS a ON a.parent_block_hash = r.block_hash
        GROUP BY hour_start_date_time
    ),
    bids AS (
        SELECT
            toStartOfHour(slot_start_date_time) AS hour_start_date_time,
            toUInt32(count()) AS blocks_won,
            toUInt32(uniqExact(builder_index)) AS winning_builder_count,
            sum(toUInt128(value) * 1000000000) AS won_bid_value
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }} FINAL
        WHERE slot_start_date_time >= (SELECT min_hour FROM hour_bounds)
            AND slot_start_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND builder_index IS NOT NULL
        GROUP BY hour_start_date_time
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    r.hour_start_date_time AS hour_start_date_time,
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
LEFT JOIN deposits AS d ON d.hour_start_date_time = r.hour_start_date_time
LEFT JOIN exits AS e ON e.hour_start_date_time = r.hour_start_date_time
LEFT JOIN bids AS b ON b.hour_start_date_time = r.hour_start_date_time
SETTINGS parallel_distributed_insert_select = 0
