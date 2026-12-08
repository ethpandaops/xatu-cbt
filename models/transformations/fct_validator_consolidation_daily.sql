---
table: fct_validator_consolidation_daily
type: incremental
interval:
  type: slot
  max: 604800
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - validator
  - consolidation
dependencies:
  - "{{external}}.canonical_beacon_validators"
  - "{{external}}.canonical_beacon_state_pending_consolidation"
---
-- Daily ledger of EIP-7251 consolidations from Cannon's per-epoch snapshots of
-- the pending consolidation queue. Each run rewrites every day it touches, and
-- days without consolidations get zeros.
--
-- A consolidation is queued at the first snapshot holding its (source, target)
-- pair and processed at the first snapshot after the last one holding it. The
-- consolidation churn is charged for the source's effective balance when it is
-- queued, and the source's exit epoch is set to the epoch that balance fits in.
-- The churn wait is that exit epoch minus the queued epoch, and the balance then
-- moves MIN_VALIDATOR_WITHDRAWABILITY_DELAY (256) epochs after the exit epoch.
-- A slashed source moves nothing.
--
-- Cannon writes each table of a snapshot separately, so the newest snapshot read
-- is ignored: its queue may not be written yet, which would make every pair look
-- processed.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    days AS (
        SELECT toDate(fromUnixTimestamp({{ .bounds.start }})) + number AS day_start_date
        FROM numbers(toUInt64(dateDiff('day', toDate(fromUnixTimestamp({{ .bounds.start }})), toDate(fromUnixTimestamp({{ .bounds.end }}))) + 1))
    ),
    window_epochs AS (
        SELECT DISTINCT epoch
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND `index` = 0
          AND epoch_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }}))) - INTERVAL 384 SECOND
          AND epoch_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY + INTERVAL 768 SECOND
    ),
    epochs AS (
        SELECT epoch
        FROM window_epochs
        WHERE epoch < (SELECT max(epoch) FROM window_epochs)
    ),
    pairs AS (
        SELECT source_index, target_index, min(epoch) AS first_epoch, max(epoch) AS last_epoch
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_pending_consolidation" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }}))) - INTERVAL 384 SECOND
          AND epoch_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY + INTERVAL 768 SECOND
          AND epoch GLOBAL IN (SELECT epoch FROM epochs)
        GROUP BY source_index, target_index
    ),
    queued AS (
        SELECT source_index, first_epoch AS epoch
        FROM pairs
        WHERE first_epoch - 1 GLOBAL IN (SELECT epoch FROM epochs)
          AND toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + first_epoch * 384)) GLOBAL IN (SELECT day_start_date FROM days)
    ),
    processed AS (
        SELECT source_index, last_epoch + 1 AS epoch
        FROM pairs
        WHERE last_epoch + 1 GLOBAL IN (SELECT epoch FROM epochs)
          AND toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + (last_epoch + 1) * 384)) GLOBAL IN (SELECT day_start_date FROM days)
    ),
    source_states AS (
        -- Queued sources at the snapshot they were queued in, processed sources at
        -- the snapshot before their balance moved.
        SELECT epoch, `index` AS source_index, effective_balance, exit_epoch, slashed
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND (epoch_start_date_time, `index`) GLOBAL IN (
            SELECT fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + epoch * 384), source_index FROM queued
            UNION ALL
            SELECT fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + (epoch - 1) * 384), source_index FROM processed
          )
    ),
    queued_daily AS (
        SELECT
            toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + q.epoch * 384)) AS day_start_date,
            count() AS queued_count,
            sum(ifNull(s.effective_balance, 0)) AS queued_effective_balance,
            quantileExactIf(0.5)(toInt64(s.exit_epoch) - toInt64(q.epoch), s.exit_epoch < 18446744073709551615) AS churn_wait_epochs_p50,
            maxIf(toInt64(s.exit_epoch) - toInt64(q.epoch), s.exit_epoch < 18446744073709551615) AS churn_wait_epochs_max,
            countIf(s.exit_epoch < 18446744073709551615) AS waits
        FROM queued AS q
        GLOBAL LEFT JOIN source_states AS s ON s.epoch = q.epoch AND s.source_index = q.source_index
        GROUP BY day_start_date
    ),
    processed_daily AS (
        SELECT
            toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + p.epoch * 384)) AS day_start_date,
            count() AS processed_count,
            sumIf(ifNull(s.effective_balance, 0), NOT ifNull(s.slashed, false)) AS processed_effective_balance
        FROM processed AS p
        GLOBAL LEFT JOIN source_states AS s ON s.epoch = p.epoch - 1 AND s.source_index = p.source_index
        GROUP BY day_start_date
    ),
    day_snapshots AS (
        SELECT toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + epoch * 384)) AS day_start_date, max(epoch) AS snapshot_epoch
        FROM epochs
        GROUP BY day_start_date
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    d.day_start_date AS day_start_date,
    toUInt32(n.snapshot_epoch) AS epoch,
    toUInt32(ifNull(q.queued_count, 0)) AS queued_count,
    toUInt64(ifNull(q.queued_effective_balance, 0)) AS queued_effective_balance,
    toUInt32(ifNull(p.processed_count, 0)) AS processed_count,
    toUInt64(ifNull(p.processed_effective_balance, 0)) AS processed_effective_balance,
    if(ifNull(q.waits, 0) = 0, CAST(NULL AS Nullable(UInt32)), toNullable(toUInt32(greatest(0, q.churn_wait_epochs_p50)))) AS churn_wait_epochs_p50,
    if(ifNull(q.waits, 0) = 0, CAST(NULL AS Nullable(UInt32)), toNullable(toUInt32(greatest(0, q.churn_wait_epochs_max)))) AS churn_wait_epochs_max
FROM days AS d
GLOBAL INNER JOIN day_snapshots AS n ON n.day_start_date = d.day_start_date
GLOBAL LEFT JOIN queued_daily AS q ON q.day_start_date = d.day_start_date
GLOBAL LEFT JOIN processed_daily AS p ON p.day_start_date = d.day_start_date
SETTINGS join_use_nulls = 1
