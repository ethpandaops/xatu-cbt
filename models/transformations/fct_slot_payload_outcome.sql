---
table: fct_slot_payload_outcome
type: incremental
interval:
  type: slot
  max: 50000
fill:
  # Canonical blocks lag 384s and payload attestations 768s. Cover that gap, an
  # epoch for the two Cannon iterators drifting apart, and the child's slot.
  buffer: 900
schedules:
  forwardfill: "@every 30s"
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
    - "{{external}}.canonical_beacon_block_execution_payload_bid"
    - "{{transformation}}.int_block_payload_ptc_vote_canonical"
    - "{{external}}.canonical_beacon_block_payload_attestation"
---
-- The canonical block in the OR group lets pre-Gloas history run without bids or votes,
-- but an OR group never holds the range back for its other members, so this checks.
-- Canonical inputs come from Cannon after finalization. The next canonical bid
-- tells us whether its parent was full, even across missed slots. Waiting for
-- builder withdrawals would delay this by another 96 slots. Retry until ingestion
-- reaches the child bid, and until the PTC table spans the window: it has reached
-- the newest Gloas block, and its backfill has reached the first Gloas block at or
-- after the first included payload attestation. Gloas blocks the PTC table holds no
-- row for keep null votes: those before its first row, including the block the first
-- attestations voted for, and any it skipped once processed.
WITH
    gloas AS (
        SELECT slot_start_date_time
        FROM {{ index .dep "{{transformation}}" "int_block_canonical" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
          AND block_version NOT IN ('phase0', 'altair', 'bellatrix', 'capella', 'deneb', 'electra', 'fulu')
    ),
    (SELECT max(slot_start_date_time) FROM gloas) AS latest_gloas,
    (SELECT min(slot_start_date_time)
     FROM {{ index .dep "{{external}}" "canonical_beacon_block_payload_attestation" "helpers" "from" }}
     WHERE meta_network_name = '{{ .env.NETWORK }}') AS first_attestation,
    (SELECT minOrNull(slot_start_date_time) FROM gloas WHERE slot_start_date_time >= first_attestation) AS first_attested_gloas,
    (SELECT min(slot_start_date_time)
     FROM {{ index .dep "{{transformation}}" "int_block_payload_ptc_vote_canonical" "helpers" "from" }}) AS first_vote,
    (SELECT max(slot_start_date_time)
     FROM {{ index .dep "{{transformation}}" "int_block_payload_ptc_vote_canonical" "helpers" "from" }}) AS last_vote
SELECT throwIf(
    latest_gloas > toDateTime(0) AND (
        NOT EXISTS (
            SELECT 1 FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }}
            WHERE meta_network_name = '{{ .env.NETWORK }}' AND slot_start_date_time > latest_gloas
            LIMIT 1
        )
        OR latest_gloas > last_vote
        OR ifNull(first_attested_gloas < first_vote, false)
    ),
    'Waiting for the next canonical bid and included PTC votes'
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
    -- Include one successor beyond the window. Its parent root must match
    -- the bid under test, so gaps in the bid feed cannot look like empties.
    bids AS (
        SELECT slot, block_root, builder_index, block_hash, parent_block_root, parent_block_hash
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
        UNION ALL
        (SELECT slot, block_root, builder_index, block_hash, parent_block_root, parent_block_hash
         FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_payload_bid" "helpers" "from" }} FINAL
         WHERE meta_network_name = '{{ .env.NETWORK }}' AND slot_start_date_time > fromUnixTimestamp({{ .bounds.end }})
         ORDER BY slot_start_date_time LIMIT 1)
    ),
    delivery AS (
        SELECT slot, block_root, ifNull(builder_index, 0) AS winning_builder, isNull(builder_index) AS self_build,
            if(leadInFrame(parent_block_root) OVER w = block_root,
               leadInFrame(parent_block_hash) OVER w = block_hash, NULL) AS payload_delivered
        FROM bids
        WINDOW w AS (ORDER BY slot ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING)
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
    s.winning_builder AS builder_index,
    s.self_build AS is_self_build,
    v.ptc_validators AS ptc_validators,
    v.payload_present_votes AS payload_present_votes,
    v.blob_data_available_votes AS blob_data_available_votes
FROM proposals AS p
GLOBAL LEFT JOIN blocks AS b ON p.slot = b.slot AND p.block_root = b.block_root
GLOBAL LEFT JOIN delivery AS s ON p.slot = s.slot AND p.block_root = s.block_root
GLOBAL LEFT JOIN votes AS v ON p.slot = v.slot AND p.block_root = v.block_root
SETTINGS join_use_nulls = 1, parallel_distributed_insert_select = 0
