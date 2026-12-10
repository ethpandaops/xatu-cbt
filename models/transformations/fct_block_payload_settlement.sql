---
table: fct_block_payload_settlement
type: incremental
interval:
  type: slot
  max: 50000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 1m"
tags:
  - slot
  - payload
  - bid
  - builder
  - epbs
  - glamsterdam
dependencies:
  - "{{external}}.canonical_beacon_block_execution_payload_bid"
  - "{{external}}.canonical_beacon_block_withdrawal"
---
-- Gloas (ePBS): one row per canonical block with a winning bid, saying whether the builder's payload became
-- canonical and whether the chain paid the bid to the proposer.
--
-- payload_delivered: the next canonical block's bid builds on this bid's block hash, so the payload took
-- effect. When the builder withheld it, or revealed it too late for the next proposer, the next bid builds on
-- the payload before it. This is the rule fct_block_payload uses for a full payload. It can differ from the
-- payload timeliness committee's vote in fct_block_payload_status_*, which records whether the payload was
-- seen in time, not whether the chain built on it.
--
-- Payment: the chain pays a bid as a builder withdrawal to the bid's fee recipient. It is paid within a few
-- slots when the payload lands, and at an epoch boundary when it did not land but same-slot attesters reached
-- the builder-payment quorum, so a payment is looked for up to 96 slots (3 epochs) after the bid. xatu stores a
-- builder withdrawal's validator index (2^40 + builder index) truncated to UInt32, which leaves the bare builder
-- index, so the match is on builder index, fee recipient and amount. A withdrawal pays one bid: when several
-- bids of the same builder, recipient and amount precede it, it settles the latest of them, and a bid takes the
-- first withdrawal that settles it. Cannon before v2.1.0 also stored the withdrawals of payloads no later block
-- built on, which repeat the withdrawal index of the real one, so each withdrawal index counts once, at the
-- last slot that carries it.
--
-- builder_index is 0 for a self-build, with is_self_build set, as in fct_builder_performance_daily. Values are
-- Gwei on the wire and stored as wei, as fct_block_payload_bid stores them. payment_status is no_payment for a
-- bid of zero, which is what a self-build bids.
--
-- Settling a bid needs the 96 slots after it, so a run over [start, end] writes the bids of [start - 96 slots,
-- end - 96 slots]: everything it reads is inside the range CBT has data for, every bid is written by exactly one
-- run, and the newest 96 slots are written by a later run.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    bids AS (
        SELECT
            slot,
            slot_start_date_time,
            epoch,
            epoch_start_date_time,
            block_root,
            builder_index,
            block_hash,
            parent_block_hash,
            lower(fee_recipient) AS fee_recipient,
            value,
            execution_payment
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 1152 SECOND
                AND fromUnixTimestamp({{ .bounds.end }})
            AND meta_network_name = '{{ .env.NETWORK }}'
    ),
    next_bids AS (
        SELECT
            slot,
            leadInFrame(parent_block_hash) OVER (ORDER BY slot ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS next_parent_block_hash,
            leadInFrame(slot) OVER (ORDER BY slot ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS next_slot
        FROM bids
    ),
    payments AS (
        SELECT
            withdrawal_index,
            max(slot) AS paid_slot,
            any(toUInt64(withdrawal_validator_index)) AS builder_index,
            any(lower(withdrawal_address)) AS fee_recipient,
            any(toUInt64(withdrawal_amount)) AS amount
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_withdrawal" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 1152 SECOND
                AND fromUnixTimestamp({{ .bounds.end }})
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND withdrawal_type = 'builder'
        GROUP BY withdrawal_index
    ),
    settled AS (
        SELECT
            p.withdrawal_index AS withdrawal_index,
            any(p.paid_slot) AS paid_slot,
            max(b.slot) AS bid_slot
        FROM payments AS p
        INNER JOIN bids AS b
            ON b.builder_index = p.builder_index
            AND b.fee_recipient = p.fee_recipient
            AND b.value = p.amount
        WHERE b.slot < p.paid_slot
            AND b.slot + 96 >= p.paid_slot
            AND b.value > 0
        GROUP BY p.withdrawal_index
    ),
    matched AS (
        SELECT
            bid_slot AS slot,
            min(paid_slot) AS paid_slot
        FROM settled
        GROUP BY bid_slot
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    b.slot AS slot,
    b.slot_start_date_time AS slot_start_date_time,
    b.epoch AS epoch,
    b.epoch_start_date_time AS epoch_start_date_time,
    b.block_root AS block_root,
    ifNull(b.builder_index, 0) AS builder_index,
    b.builder_index IS NULL AS is_self_build,
    b.block_hash AS block_hash,
    b.fee_recipient AS fee_recipient,
    toUInt128(b.value) * 1000000000 AS value,
    toUInt128(b.execution_payment) * 1000000000 AS execution_payment,
    n.next_slot > b.slot AND n.next_parent_block_hash = b.block_hash AS payload_delivered,
    multiIf(b.value = 0, 'no_payment', m.paid_slot IS NOT NULL, 'paid', 'unpaid') AS payment_status,
    m.paid_slot AS paid_slot,
    if(m.paid_slot IS NULL, NULL, toUInt32(m.paid_slot - b.slot)) AS settlement_delay_slots
FROM bids AS b
INNER JOIN next_bids AS n ON n.slot = b.slot
LEFT JOIN matched AS m ON m.slot = b.slot
WHERE b.slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 1152 SECOND
        AND fromUnixTimestamp({{ .bounds.end }}) - INTERVAL 1152 SECOND
SETTINGS parallel_distributed_insert_select = 0, join_use_nulls = 1
