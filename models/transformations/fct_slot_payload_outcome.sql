---
table: fct_slot_payload_outcome
type: incremental
interval:
  type: slot
  max: 50000
fill:
  # Settlement needs 96 future slots plus withdrawal ingestion. Let it catch up
  # before attempting a range. The watermark check below covers longer delays.
  buffer: 3600
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 1m"
tags:
  - slot
  - block
  - payload
  - epbs
  - canonical
dependencies:
  - "{{transformation}}.fct_block_proposer"
  - "{{transformation}}.int_block_canonical"
  - - "{{transformation}}.int_block_canonical"
    - "{{transformation}}.fct_block_payload_settlement"
    - "{{transformation}}.int_block_payload_ptc_vote_canonical"
---
-- The canonical block in the OR group lets pre-Gloas history run without bids or votes.
-- Settlement trails proposals by at least 96 slots. CBT does not revisit a finished
-- range, so retry while either Gloas input is still behind the newest block in it.
WITH
    (SELECT max(slot_start_date_time)
     FROM {{ index .dep "{{transformation}}" "int_block_canonical" "helpers" "from" }} FINAL
     WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
       AND block_version NOT IN ('phase0', 'altair', 'bellatrix', 'capella', 'deneb', 'electra', 'fulu')) AS latest_gloas
SELECT throwIf(
    latest_gloas > (SELECT max(slot_start_date_time) FROM {{ index .dep "{{transformation}}" "fct_block_payload_settlement" "helpers" "from" }})
    OR latest_gloas > (SELECT max(slot_start_date_time) FROM {{ index .dep "{{transformation}}" "int_block_payload_ptc_vote_canonical" "helpers" "from" }}),
    'Waiting for canonical payload settlement and PTC votes for this range'
);

-- A canonical pre-Gloas block carried its payload. An orphan is a missed slot
-- for this comparison. Keep its proposal status and root for separate analysis.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    proposals AS (
        SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, block_root, status, proposer_validator_index
        FROM {{ index .dep "{{transformation}}" "fct_block_proposer" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    blocks AS (
        SELECT slot, block_root, block_version
        FROM {{ index .dep "{{transformation}}" "int_block_canonical" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    settlements AS (
        SELECT slot, block_root, builder_index, is_self_build, payload_delivered
        FROM {{ index .dep "{{transformation}}" "fct_block_payload_settlement" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    votes AS (
        SELECT slot, block_root, ptc_validators, payload_present_votes, blob_data_available_votes
        FROM {{ index .dep "{{transformation}}" "int_block_payload_ptc_vote_canonical" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    p.slot AS slot, p.slot_start_date_time AS slot_start_date_time,
    p.epoch AS epoch, p.epoch_start_date_time AS epoch_start_date_time,
    toUInt8(p.slot % 32) AS slot_in_epoch,
    p.proposer_validator_index AS proposer_validator_index,
    p.block_root AS block_root,
    p.status AS proposal_status,
    multiIf(
        p.status != 'canonical', 'missed',
        b.block_version IN ('phase0', 'altair', 'bellatrix', 'capella', 'deneb', 'electra', 'fulu'), 'full',
        isNull(s.payload_delivered), 'unknown',
        s.payload_delivered, 'full', 'empty'
    ) AS payload_outcome,
    s.builder_index AS builder_index,
    s.is_self_build AS is_self_build,
    v.ptc_validators AS ptc_validators,
    v.payload_present_votes AS payload_present_votes,
    v.blob_data_available_votes AS blob_data_available_votes
FROM proposals AS p
GLOBAL LEFT JOIN blocks AS b ON p.slot = b.slot AND p.block_root = b.block_root
GLOBAL LEFT JOIN settlements AS s ON p.slot = s.slot AND p.block_root = s.block_root
GLOBAL LEFT JOIN votes AS v ON p.slot = v.slot AND p.block_root = v.block_root
SETTINGS join_use_nulls = 1, parallel_distributed_insert_select = 0
