---
table: fct_builder_performance_hourly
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
  - payload
  - bid
  - builder
  - epbs
  - glamsterdam
dependencies:
  - "{{transformation}}.fct_block_payload_settlement"
---
-- Gloas (ePBS): per hour and builder, the blocks it won, whether it delivered their payloads, and whether the
-- chain paid its bids to the proposers. Self-builds are one row per hour with builder_index 0 and is_self_build
-- set, which keeps them apart from builder 0, as in fct_block_payload_settlement.
--
-- withheld_count counts won blocks whose payload did not become canonical, including a payload revealed too
-- late for the next proposer. unpaid_count counts non-zero bids no builder withdrawal paid within 96 slots,
-- which happens when the payload did not land and the slot's attesters stayed below the builder-payment quorum.
--
-- fct_block_payload_settlement writes a bid 96 slots (1,152 s) after the range that covers it, so the hours are
-- taken from 1,152 s before this run's range: an hour's last slots are only written once a range past its end
-- has run, and that run must still rewrite the hour. The ReplacingMergeTree keeps the latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    hour_bounds AS (
        SELECT
            toStartOfHour(fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 1152 SECOND) AS min_hour,
            toStartOfHour(fromUnixTimestamp({{ .bounds.end }})) AS max_hour
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toStartOfHour(s.slot_start_date_time) AS hour_start_date_time,
    s.builder_index AS builder_index,
    s.is_self_build AS is_self_build,
    toUInt32(count()) AS blocks_won,
    toUInt32(countIf(s.payload_delivered)) AS delivered_count,
    toUInt32(countIf(NOT s.payload_delivered)) AS withheld_count,
    toUInt32(countIf(s.payment_status = 'paid')) AS paid_count,
    toUInt32(countIf(s.payment_status = 'unpaid')) AS unpaid_count,
    sum(s.value) AS value,
    sumIf(s.value, s.payment_status = 'paid') AS paid_value,
    sumIf(s.value, s.payment_status = 'unpaid') AS unpaid_value,
    sum(s.execution_payment) AS execution_payment,
    round(avgIf(s.settlement_delay_slots, s.payment_status = 'paid'), 4) AS avg_settlement_delay_slots,
    maxIf(s.settlement_delay_slots, s.payment_status = 'paid') AS max_settlement_delay_slots
FROM {{ index .dep "{{transformation}}" "fct_block_payload_settlement" "helpers" "from" }} AS s FINAL
WHERE s.slot_start_date_time >= (SELECT min_hour FROM hour_bounds)
    AND s.slot_start_date_time < (SELECT max_hour FROM hour_bounds) + INTERVAL 1 HOUR
GROUP BY hour_start_date_time, builder_index, is_self_build
SETTINGS parallel_distributed_insert_select = 0
