---
table: fct_builder_performance_daily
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
  - payload
  - bid
  - builder
  - epbs
  - glamsterdam
dependencies:
  - "{{transformation}}.fct_block_payload_settlement"
---
-- Gloas (ePBS): per day and builder, the blocks it won, whether it delivered their payloads, and whether the
-- chain paid its bids to the proposers. Self-builds are one row per day under builder index 2^64 - 1, the
-- BUILDER_INDEX_SELF_BUILD sentinel of the consensus spec.
--
-- withheld_count counts won blocks whose payload did not become canonical. unpaid_count counts non-zero bids no
-- builder withdrawal paid within 96 slots, which happens when the payload did not land and the slot's attesters
-- stayed below the builder-payment quorum.
--
-- The slot range is widened to the whole days it touches, so the day at the head is rewritten with its later
-- slots and the ReplacingMergeTree keeps the latest row.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    day_bounds AS (
        SELECT
            toDate(min(slot_start_date_time)) AS min_day,
            toDate(max(slot_start_date_time)) AS max_day
        FROM {{ index .dep "{{transformation}}" "fct_block_payload_settlement" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toDate(s.slot_start_date_time) AS day_start_date,
    ifNull(s.builder_index, 18446744073709551615) AS builder_index,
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
WHERE toDate(s.slot_start_date_time) BETWEEN (SELECT min_day FROM day_bounds) AND (SELECT max_day FROM day_bounds)
GROUP BY day_start_date, builder_index, is_self_build
SETTINGS parallel_distributed_insert_select = 0
