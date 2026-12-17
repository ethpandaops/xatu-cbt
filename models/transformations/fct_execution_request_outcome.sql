---
table: fct_execution_request_outcome
type: incremental
interval:
  type: slot
  max: 86400
fill:
  buffer: 3600
schedules:
  forwardfill: "@every 15m"
  backfill: "@every 30s"
tags:
  - validator
  - execution_request
dependencies:
  - "{{transformation}}.fct_validator_event"
  - "{{transformation}}.dim_validator_pubkey"
  - "{{external}}.canonical_beacon_block"
  - "{{external}}.canonical_beacon_block_execution_request_deposit"
  - "{{external}}.canonical_beacon_block_execution_request_withdrawal"
  - "{{external}}.canonical_beacon_block_execution_request_consolidation"
  - "{{external}}.canonical_beacon_state_pending_deposit"
  - "{{external}}.canonical_beacon_state_pending_partial_withdrawal"
  # The builder registry is empty before Gloas, so the validators table stands in
  # for it until then.
  - [
    "{{external}}.canonical_beacon_state_builder",
    "{{external}}.canonical_beacon_validators"
  ]
  - "{{external}}.canonical_beacon_validators"
  - "{{external}}.canonical_beacon_validators_withdrawal_credentials"
---
-- What the beacon chain did with every execution layer request (EIP-6110 deposits,
-- EIP-7002 exits and partial withdrawals, EIP-7251 consolidations and switches to
-- compounding credentials): applied, rejected with the reason, pending, or
-- unknown. The chain accepts every request into a block but ignores the ones
-- that fail its checks, so rejections leave no other trace. Gloas builder
-- deposit and exit requests are not covered.
--
-- Whether a withdrawal or consolidation request was applied comes from
-- fct_validator_event, which only writes operations that took effect. The model
-- stays an hour behind it (fill.buffer), since it writes a request once the next
-- epoch's state is read, up to one run later. Requests are read again for one
-- extra hour before the interval, as in fct_validator_event, so ones whose
-- snapshots arrived late are resolved too. A request that did not apply gets the
-- first check it fails, in the order the consensus specs check them, from the
-- state snapshot before it (the snapshot of epoch ceil(s / 32) - 1 for a request
-- applied at slot s, as in fct_validator_event) and the one after it. Exits and
-- consolidations started earlier in the same epoch show up in the snapshot
-- after, so they count as already exiting. The status is unknown, not rejected,
-- when the request passes every check the snapshots show, or when its validator
-- started exiting in that epoch and no operation in fct_validator_event explains
-- it. These are the cases fct_validator_event cannot settle (several requests
-- for one validator in an epoch where only some applied). The pending partial
-- withdrawal and consolidation queue limits are not checked.
--
-- Deposit requests always join the pending deposit queue. They are written as
-- pending when included, and again when they leave the queue: applied when their
-- pubkey has a validator after that epoch, or for builder (0xb0) credentials,
-- which the Gloas upgrade moves to the builder registry, a builder registered
-- before that epoch. Otherwise rejected: the chain drops a deposit for a new
-- validator or builder whose deposit message does not verify. A deposit that leaves the queue across a gap in the
-- snapshots stays pending. Deposits
-- for exited validators that are not yet withdrawable are postponed to the back
-- of the queue, so they stay pending. Resolved rows have a higher version than
-- pending ones, whichever run writes them first.
--
-- Xatu stores an unset epoch as NULL in older data and as FAR_FUTURE_EPOCH
-- (2^64 - 1) in newer data, so both mean unset.

-- Withdrawal and consolidation requests.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    -- Requests from one more epoch before that are read too, so requests earlier
    -- in the same epoch are known when checking the pending balance.
    requests AS (
        SELECT
            *,
            slot + if(block_version IN ('phase0', 'altair', 'bellatrix', 'capella', 'deneb', 'electra', 'fulu'), 0, 1) AS applied_slot,
            toUInt32(intDiv(applied_slot, 32)) AS applied_epoch,
            toUInt32(intDiv(applied_slot + 31, 32)) AS after_epoch,
            epoch_start_date_time + toIntervalSecond((after_epoch - epoch) * 384) AS after_epoch_start_date_time,
            slot_start_date_time >= fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 1 HOUR AS in_bounds
        FROM (
            SELECT
                slot, slot_start_date_time, epoch, epoch_start_date_time,
                toString(block_root) AS block_root, block_version, position_in_block,
                0 AS request_order,
                if(amount = 0, 'exit_request', 'withdrawal_request') AS request_type,
                lower(toString(source_address)) AS source,
                validator_pubkey AS pubkey,
                CAST(NULL AS Nullable(String)) AS target,
                toNullable(toUInt64(amount)) AS requested_amount
            FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_request_withdrawal" "helpers" "from" }} FINAL
            WHERE meta_network_name = '{{ .env.NETWORK }}'
              AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 1 HOUR - INTERVAL 384 SECOND AND fromUnixTimestamp({{ .bounds.end }})
            UNION ALL
            SELECT
                slot, slot_start_date_time, epoch, epoch_start_date_time,
                toString(block_root) AS block_root, block_version, position_in_block,
                1 AS request_order,
                if(source_pubkey = target_pubkey, 'switch_to_compounding', 'consolidation') AS request_type,
                lower(toString(source_address)) AS source,
                source_pubkey AS pubkey,
                if(source_pubkey = target_pubkey, CAST(NULL AS Nullable(String)), toNullable(target_pubkey)) AS target,
                CAST(NULL AS Nullable(UInt64)) AS requested_amount
            FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_request_consolidation" "helpers" "from" }} FINAL
            WHERE meta_network_name = '{{ .env.NETWORK }}'
              AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 1 HOUR - INTERVAL 384 SECOND AND fromUnixTimestamp({{ .bounds.end }})
        )
    ),
    blocks AS (
        SELECT slot, toNullable(toUInt64(execution_payload_block_number)) AS execution_block_number
        FROM {{ index .dep "{{external}}" "canonical_beacon_block" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 1 HOUR - INTERVAL 384 SECOND AND fromUnixTimestamp({{ .bounds.end }})
          AND slot GLOBAL IN (SELECT slot FROM requests)
    ),
    indexed AS (
        SELECT pubkey, validator_index
        FROM `{{ .self.database }}`.`dim_validator_pubkey` FINAL
        WHERE pubkey GLOBAL IN (SELECT pubkey FROM requests)
           OR pubkey GLOBAL IN (SELECT assumeNotNull(target) FROM requests WHERE target IS NOT NULL)
    ),
    resolved AS (
        SELECT
            q.slot AS slot, q.slot_start_date_time AS slot_start_date_time,
            q.epoch AS epoch, q.epoch_start_date_time AS epoch_start_date_time,
            q.block_root AS block_root, q.block_version AS block_version,
            q.position_in_block AS position_in_block, q.request_order AS request_order,
            q.request_type AS request_type, q.source AS source_address,
            q.pubkey AS pubkey, q.target AS target_pubkey,
            q.requested_amount AS requested_amount,
            q.applied_slot AS applied_slot, q.applied_epoch AS applied_epoch,
            q.after_epoch AS after_epoch, q.after_epoch_start_date_time AS after_epoch_start_date_time,
            q.in_bounds AS in_bounds,
            s.validator_index AS source_index,
            t.validator_index AS target_index
        FROM requests AS q
        GLOBAL LEFT JOIN indexed AS s ON s.pubkey = q.pubkey
        GLOBAL LEFT JOIN indexed AS t ON t.pubkey = q.target
    ),
    involved AS (
        SELECT after_epoch_start_date_time, assumeNotNull(source_index) AS validator_index FROM resolved WHERE source_index IS NOT NULL
        UNION ALL
        SELECT after_epoch_start_date_time, assumeNotNull(target_index) AS validator_index FROM resolved WHERE target_index IS NOT NULL
    ),
    snapshots AS (
        SELECT DISTINCT epoch_start_date_time
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND `index` = 0
          AND epoch_start_date_time GLOBAL IN (
            SELECT after_epoch_start_date_time FROM resolved
            UNION ALL
            SELECT after_epoch_start_date_time - INTERVAL 384 SECOND FROM resolved
          )
    ),
    state AS (
        SELECT
            epoch_start_date_time, `index` AS validator_index, balance, effective_balance,
            if(activation_epoch = 18446744073709551615, NULL, activation_epoch) AS activation_epoch,
            if(exit_epoch = 18446744073709551615, NULL, exit_epoch) AS exit_epoch
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time GLOBAL IN (
            SELECT after_epoch_start_date_time FROM involved
            UNION ALL
            SELECT after_epoch_start_date_time - INTERVAL 384 SECOND FROM involved
          )
          AND (epoch_start_date_time, `index`) GLOBAL IN (
            SELECT after_epoch_start_date_time, validator_index FROM involved
            UNION ALL
            SELECT after_epoch_start_date_time - INTERVAL 384 SECOND, validator_index FROM involved
          )
          AND `index` GLOBAL IN (SELECT validator_index FROM involved)
    ),
    pending_partials AS (
        SELECT epoch_start_date_time, validator_index, sum(toUInt64(amount)) AS pending_amount
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_pending_partial_withdrawal" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time GLOBAL IN (SELECT after_epoch_start_date_time - INTERVAL 384 SECOND FROM involved)
          AND validator_index GLOBAL IN (SELECT validator_index FROM involved)
        GROUP BY epoch_start_date_time, validator_index
    ),
    -- 0x01 and 0x02 credentials of a validator share one address.
    credentials AS (
        SELECT
            `index` AS validator_index,
            min(substring(withdrawal_credentials, 1, 4)) AS initial_type,
            lower(concat('0x', substring(argMax(withdrawal_credentials, withdrawal_credentials), 27, 40))) AS withdrawal_address
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators_withdrawal_credentials" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND `index` GLOBAL IN (SELECT validator_index FROM involved)
        GROUP BY `index`
    ),
    events AS (
        SELECT validator_index, event_type, slot, event_position, amount
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }} FINAL
        WHERE validator_index GLOBAL IN (SELECT validator_index FROM involved)
          AND event_type IN (
            'bls_to_execution_change', 'switch_to_compounding', 'exit_request', 'withdrawal_request',
            'consolidation_source', 'voluntary_exit', 'slashed'
          )
    ),
    -- When each validator got an execution address (0x00 to 0x01) and switched to
    -- compounding (0x01 to 0x02).
    credential_changes AS (
        SELECT
            validator_index,
            minIfOrNull(slot, event_type = 'bls_to_execution_change') AS address_slot,
            minIfOrNull(slot, event_type = 'switch_to_compounding') AS compounding_slot,
            argMinIf(event_position, slot, event_type = 'switch_to_compounding') AS compounding_position
        FROM events
        GROUP BY validator_index
    ),
    validator_credentials AS (
        SELECT
            c.validator_index AS validator_index,
            c.initial_type AS initial_type,
            c.withdrawal_address AS withdrawal_address,
            h.address_slot AS address_slot,
            h.compounding_slot AS compounding_slot,
            h.compounding_position AS compounding_position
        FROM credentials AS c
        GLOBAL LEFT JOIN credential_changes AS h ON h.validator_index = c.validator_index
    ),
    applied AS (
        SELECT
            if(event_type = 'consolidation_source', 'consolidation', event_type) AS request_type,
            validator_index, slot, toUInt32(event_position) AS position_in_block, amount
        FROM events
        WHERE event_type IN ('exit_request', 'withdrawal_request', 'switch_to_compounding', 'consolidation_source')
    ),
    -- Operations that start an exit, by the epoch whose snapshot first shows them.
    -- Execution requests are listed for the next epoch too, as from Gloas they
    -- apply at the next block.
    exit_operations AS (
        SELECT validator_index, toUInt32(intDiv(slot + 31, 32)) AS after_epoch
        FROM events
        WHERE event_type IN ('exit_request', 'consolidation_source', 'voluntary_exit', 'slashed')
        UNION DISTINCT
        SELECT validator_index, toUInt32(intDiv(slot + 32, 32)) AS after_epoch
        FROM events
        WHERE event_type IN ('exit_request', 'consolidation_source')
    ),
    -- The consolidation churn limit is read from the total active balance at the
    -- latest snapshot before a consolidation request in the interval.
    churn_snapshot AS (
        SELECT max(after_epoch_start_date_time) - INTERVAL 384 SECOND AS epoch_start_date_time
        FROM resolved
        WHERE request_type = 'consolidation'
    ),
    total_active AS (
        SELECT sum(ifNull(effective_balance, 0)) AS total_active_balance
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time = (SELECT epoch_start_date_time FROM churn_snapshot)
          AND status IN ('active_ongoing', 'active_exiting', 'active_slashed')
    ),
    checked AS (
        SELECT
            r.slot AS slot, r.slot_start_date_time AS slot_start_date_time,
            r.epoch AS epoch, r.epoch_start_date_time AS epoch_start_date_time,
            r.block_root AS block_root, r.position_in_block AS position_in_block,
            r.request_order AS request_order, r.request_type AS request_type,
            r.source_address AS source_address, r.pubkey AS pubkey, r.target_pubkey AS target_pubkey,
            r.requested_amount AS requested_amount,
            r.after_epoch AS after_epoch, r.after_epoch_start_date_time AS after_epoch_start_date_time,
            r.in_bounds AS in_bounds, r.source_index AS source_index, r.target_index AS target_index,
            sb.epoch_start_date_time IS NOT NULL AND sa.epoch_start_date_time IS NOT NULL AS snapshots_read,
            ap.validator_index IS NOT NULL AS is_applied,
            eb.execution_block_number AS execution_block_number,
            ap.amount AS applied_amount,

            -- Credential type when the request was processed.
            multiIf(
                cs.initial_type = '0x02', '0x02',
                cs.initial_type = '0x01' OR (cs.address_slot IS NOT NULL AND cs.address_slot <= r.slot),
                    if(cs.compounding_slot IS NOT NULL AND (cs.compounding_slot, 1, cs.compounding_position) < (r.slot, r.request_order, r.position_in_block), '0x02', '0x01'),
                '0x00'
            ) AS source_type,
            multiIf(
                ct.initial_type = '0x02', '0x02',
                ct.compounding_slot IS NOT NULL AND (ct.compounding_slot, 1, ct.compounding_position) < (r.slot, r.request_order, r.position_in_block), '0x02',
                '0x00'
            ) AS target_type,

            r.source_index IS NOT NULL AND bs.validator_index IS NOT NULL AS source_known,
            r.target_index IS NOT NULL AND bt.validator_index IS NOT NULL AS target_known,
            source_type IN ('0x01', '0x02') AND r.source_address = cs.withdrawal_address AS source_authorized,
            bs.activation_epoch IS NOT NULL AND bs.activation_epoch <= r.applied_epoch
              AND (bs.exit_epoch IS NULL OR r.applied_epoch < bs.exit_epoch) AS source_active,
            bt.activation_epoch IS NOT NULL AND bt.activation_epoch <= r.applied_epoch
              AND (bt.exit_epoch IS NULL OR r.applied_epoch < bt.exit_epoch) AS target_active,
            bs.exit_epoch IS NOT NULL OR as_.exit_epoch IS NOT NULL AS source_exiting,
            bs.validator_index IS NOT NULL AND bs.exit_epoch IS NULL AND as_.exit_epoch IS NOT NULL
              AND eo.validator_index IS NULL AS source_exit_unexplained,
            bt.exit_epoch IS NOT NULL OR at.exit_epoch IS NOT NULL AS target_exiting,
            r.applied_epoch >= ifNull(bs.activation_epoch, 0) + 256 AS source_seasoned,
            ifNull(pp.pending_amount, 0) AS queued_pending_amount,
            ifNull(bs.balance, 0) AS source_balance,
            ifNull(bs.effective_balance, 0) AS source_effective_balance,

            intDiv((SELECT total_active_balance FROM total_active), 65536) AS churn_quotient,
            churn_quotient - churn_quotient % 1000000000 AS balance_churn,
            (SELECT total_active_balance FROM total_active) > 0 AND if(
                r.block_version IN ('phase0', 'altair', 'bellatrix', 'capella', 'deneb', 'electra', 'fulu'),
                greatest(balance_churn, 128000000000) - least(greatest(balance_churn, 128000000000), 256000000000),
                balance_churn
            ) <= 32000000000 AS churn_too_low
        FROM resolved AS r
        GLOBAL LEFT JOIN blocks AS eb ON eb.slot = r.slot
        GLOBAL LEFT JOIN snapshots AS sb ON sb.epoch_start_date_time = r.after_epoch_start_date_time - INTERVAL 384 SECOND
        GLOBAL LEFT JOIN snapshots AS sa ON sa.epoch_start_date_time = r.after_epoch_start_date_time
        GLOBAL LEFT JOIN applied AS ap
            ON ap.request_type = r.request_type AND ap.validator_index = r.source_index
           AND ap.slot = r.slot AND ap.position_in_block = r.position_in_block
        GLOBAL LEFT JOIN validator_credentials AS cs ON cs.validator_index = r.source_index
        GLOBAL LEFT JOIN validator_credentials AS ct ON ct.validator_index = r.target_index
        GLOBAL LEFT JOIN state AS bs ON bs.validator_index = r.source_index AND bs.epoch_start_date_time = r.after_epoch_start_date_time - INTERVAL 384 SECOND
        GLOBAL LEFT JOIN state AS as_ ON as_.validator_index = r.source_index AND as_.epoch_start_date_time = r.after_epoch_start_date_time
        GLOBAL LEFT JOIN state AS bt ON bt.validator_index = r.target_index AND bt.epoch_start_date_time = r.after_epoch_start_date_time - INTERVAL 384 SECOND
        GLOBAL LEFT JOIN state AS at ON at.validator_index = r.target_index AND at.epoch_start_date_time = r.after_epoch_start_date_time
        GLOBAL LEFT JOIN pending_partials AS pp ON pp.validator_index = r.source_index AND pp.epoch_start_date_time = r.after_epoch_start_date_time - INTERVAL 384 SECOND
        GLOBAL LEFT JOIN exit_operations AS eo ON eo.validator_index = r.source_index AND eo.after_epoch = r.after_epoch
    ),
    -- Partial withdrawals applied earlier in the same epoch add to the pending
    -- balance, as they are not in the snapshot before.
    with_window AS (
        SELECT
            *,
            sumIf(ifNull(applied_amount, 0), request_type = 'withdrawal_request' AND is_applied) OVER (
                PARTITION BY source_index, after_epoch
                ORDER BY slot, request_order, position_in_block
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ) AS window_pending_amount
        FROM checked
    ),
    classified AS (
        SELECT
            *,
            multiIf(
                request_type = 'exit_request', multiIf(
                    NOT source_known, 'unknown_validator',
                    NOT source_authorized, 'source_address_mismatch',
                    NOT source_active, 'not_active',
                    source_exiting, 'already_exiting',
                    NOT source_seasoned, 'not_active_long_enough',
                    queued_pending_amount + window_pending_amount > 0, 'pending_withdrawals',
                    ''
                ),
                request_type = 'withdrawal_request', multiIf(
                    NOT source_known, 'unknown_validator',
                    NOT source_authorized, 'source_address_mismatch',
                    NOT source_active, 'not_active',
                    source_exiting, 'already_exiting',
                    NOT source_seasoned, 'not_active_long_enough',
                    source_type != '0x02', 'not_compounding',
                    source_effective_balance < 32000000000, 'insufficient_effective_balance',
                    source_balance <= 32000000000 + queued_pending_amount + window_pending_amount, 'no_excess_balance',
                    ''
                ),
                request_type = 'switch_to_compounding', multiIf(
                    NOT source_known, 'unknown_validator',
                    NOT source_authorized, 'source_address_mismatch',
                    source_type = '0x02', 'already_compounding',
                    NOT source_active, 'not_active',
                    source_exiting, 'already_exiting',
                    ''
                ),
                multiIf(
                    churn_too_low, 'consolidation_churn_too_low',
                    NOT source_known, 'unknown_validator',
                    NOT target_known, 'unknown_target',
                    NOT source_authorized, 'source_address_mismatch',
                    target_type != '0x02', 'target_not_compounding',
                    NOT source_active, 'not_active',
                    NOT target_active, 'target_not_active',
                    source_exiting, 'already_exiting',
                    target_exiting, 'target_exiting',
                    NOT source_seasoned, 'not_active_long_enough',
                    queued_pending_amount + window_pending_amount > 0, 'pending_withdrawals',
                    ''
                )
            ) AS reason,
            multiIf(
                NOT snapshots_read, 'pending',
                is_applied, 'applied',
                reason = '' OR (request_type = 'exit_request' AND source_exit_unexplained), 'unknown',
                'rejected'
            ) AS outcome
        FROM with_window
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt64({{ .task.start }}) + if(snapshots_read, 4294967296, 0) AS version,
    slot,
    slot_start_date_time,
    epoch,
    epoch_start_date_time,
    block_root,
    execution_block_number,
    request_type,
    position_in_block,
    toNullable(source_address) AS source_address,
    pubkey AS validator_pubkey,
    source_index AS validator_index,
    target_pubkey,
    target_index AS target_validator_index,
    CAST(NULL AS Nullable(String)) AS withdrawal_credentials,
    CAST(NULL AS Nullable(UInt64)) AS deposit_index,
    requested_amount,
    if(is_applied AND request_type = 'withdrawal_request', applied_amount, CAST(NULL AS Nullable(UInt64))) AS applied_amount,
    outcome AS status,
    if(outcome = 'rejected', reason, '') AS rejection_reason,
    if(snapshots_read, toNullable(after_epoch), CAST(NULL AS Nullable(UInt32))) AS outcome_epoch,
    if(snapshots_read, toNullable(after_epoch_start_date_time), CAST(NULL AS Nullable(DateTime))) AS outcome_epoch_start_date_time
FROM classified
WHERE in_bounds
SETTINGS join_use_nulls = 1;

-- Deposit requests included in the interval, pending until they leave the queue.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    requests AS (
        SELECT
            slot, slot_start_date_time, epoch, epoch_start_date_time,
            toString(block_root) AS block_root, position_in_block, pubkey,
            toString(withdrawal_credentials) AS withdrawal_credentials,
            toUInt64(amount) AS amount, `index` AS deposit_index
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_request_deposit" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    blocks AS (
        SELECT slot, toNullable(toUInt64(execution_payload_block_number)) AS execution_block_number
        FROM {{ index .dep "{{external}}" "canonical_beacon_block" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
          AND slot GLOBAL IN (SELECT slot FROM requests)
    ),
    indexed AS (
        SELECT pubkey, validator_index
        FROM `{{ .self.database }}`.`dim_validator_pubkey` FINAL
        WHERE pubkey GLOBAL IN (SELECT pubkey FROM requests)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt64({{ .task.start }}) AS version,
    r.slot AS slot,
    r.slot_start_date_time AS slot_start_date_time,
    r.epoch AS epoch,
    r.epoch_start_date_time AS epoch_start_date_time,
    r.block_root AS block_root,
    eb.execution_block_number AS execution_block_number,
    'deposit' AS request_type,
    r.position_in_block AS position_in_block,
    CAST(NULL AS Nullable(String)) AS source_address,
    r.pubkey AS validator_pubkey,
    i.validator_index AS validator_index,
    CAST(NULL AS Nullable(String)) AS target_pubkey,
    CAST(NULL AS Nullable(UInt32)) AS target_validator_index,
    toNullable(r.withdrawal_credentials) AS withdrawal_credentials,
    toNullable(r.deposit_index) AS deposit_index,
    toNullable(r.amount) AS requested_amount,
    CAST(NULL AS Nullable(UInt64)) AS applied_amount,
    'pending' AS status,
    '' AS rejection_reason,
    CAST(NULL AS Nullable(UInt32)) AS outcome_epoch,
    CAST(NULL AS Nullable(DateTime)) AS outcome_epoch_start_date_time
FROM requests AS r
GLOBAL LEFT JOIN blocks AS eb ON eb.slot = r.slot
GLOBAL LEFT JOIN indexed AS i ON i.pubkey = r.pubkey
SETTINGS join_use_nulls = 1;

-- Deposit requests that left the pending deposit queue at an epoch in the
-- interval: in the queue snapshot of epoch P - 1 and not in the one of epoch P.
-- Each epoch processes at most MAX_PENDING_DEPOSITS_PER_EPOCH (16) deposits from
-- the front of the queue and moves the postponed ones to the back, so only the
-- first 16 entries can leave, besides the deposits with builder credentials that
-- the Gloas upgrade takes from anywhere in the queue. The queue snapshot of epoch P is only trusted once
-- the validators snapshot of epoch P exists and the queue has rows, or held at
-- most 16 entries before (an empty queue writes no rows). Identical deposits
-- (same pubkey, credentials, amount and signature) are told apart by the slot the
-- queue records, which is the slot they were processed at (the slot that
-- included them, or from Gloas a later one), and within one block by their
-- position (the queue keeps their order).
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    snapshots AS (
        SELECT DISTINCT epoch, epoch_start_date_time
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND `index` = 0
          AND epoch_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND AND fromUnixTimestamp({{ .bounds.end }})
    ),
    queue_sizes AS (
        SELECT epoch, uniqExact(position_in_queue) AS size
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_pending_deposit" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND AND fromUnixTimestamp({{ .bounds.end }})
        GROUP BY epoch
    ),
    transitions AS (
        SELECT s.epoch AS epoch, s.epoch_start_date_time AS epoch_start_date_time
        FROM snapshots AS s
        GLOBAL INNER JOIN snapshots AS p ON p.epoch = s.epoch - 1
        GLOBAL LEFT JOIN queue_sizes AS a ON a.epoch = s.epoch
        GLOBAL LEFT JOIN queue_sizes AS b ON b.epoch = s.epoch - 1
        WHERE s.epoch_start_date_time >= fromUnixTimestamp({{ .bounds.start }})
          AND (ifNull(a.size, 0) > 0 OR ifNull(b.size, 0) <= 16)
    ),
    heads AS (
        SELECT DISTINCT pubkey
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_pending_deposit" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND AND fromUnixTimestamp({{ .bounds.end }}) - INTERVAL 384 SECOND
          AND (position_in_queue < 16 OR startsWith(toString(withdrawal_credentials), '0xb0'))
          AND slot > 0
    ),
    counts AS (
        SELECT epoch, pubkey, toString(withdrawal_credentials) AS credentials, toUInt64(amount) AS deposit_amount, signature, slot, count() AS entries
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_pending_deposit" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) - INTERVAL 384 SECOND AND fromUnixTimestamp({{ .bounds.end }})
          AND pubkey GLOBAL IN (SELECT pubkey FROM heads)
          AND slot > 0
        GROUP BY epoch, pubkey, credentials, deposit_amount, signature, slot
    ),
    departed AS (
        SELECT
            t.epoch AS outcome_epoch,
            t.epoch_start_date_time AS outcome_epoch_start_date_time,
            b.pubkey AS pubkey, b.credentials AS withdrawal_credentials,
            b.deposit_amount AS amount, b.signature AS signature, b.slot AS queued_slot,
            b.entries AS entries_before,
            ifNull(a.entries, 0) AS entries_after
        FROM counts AS b
        GLOBAL INNER JOIN transitions AS t ON t.epoch = b.epoch + 1
        GLOBAL LEFT JOIN counts AS a
            ON a.epoch = b.epoch + 1 AND a.pubkey = b.pubkey AND a.credentials = b.credentials
           AND a.deposit_amount = b.deposit_amount AND a.signature = b.signature AND a.slot = b.slot
        WHERE ifNull(a.entries, 0) < b.entries
    ),
    candidates AS (
        SELECT
            slot, slot_start_date_time, epoch, epoch_start_date_time, block_version,
            toString(block_root) AS block_root, position_in_block, pubkey,
            toString(withdrawal_credentials) AS withdrawal_credentials,
            toUInt64(amount) AS amount, signature, `index` AS deposit_index
        FROM {{ index .dep "{{external}}" "canonical_beacon_block_execution_request_deposit" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND slot_start_date_time BETWEEN
            fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + (SELECT min(queued_slot) FROM departed) * 12) - INTERVAL 384 SECOND
            AND fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + (SELECT max(queued_slot) FROM departed) * 12)
          AND pubkey GLOBAL IN (SELECT pubkey FROM departed)
    ),
    matched AS (
        SELECT
            d.outcome_epoch AS outcome_epoch,
            d.outcome_epoch_start_date_time AS outcome_epoch_start_date_time,
            d.entries_before AS entries_before,
            d.entries_after AS entries_after,
            c.slot AS slot, c.slot_start_date_time AS slot_start_date_time,
            c.epoch AS epoch, c.epoch_start_date_time AS epoch_start_date_time,
            c.block_root AS block_root, c.position_in_block AS position_in_block,
            c.pubkey AS pubkey, c.withdrawal_credentials AS withdrawal_credentials,
            c.amount AS amount, c.signature AS signature, c.deposit_index AS deposit_index,
            max(c.slot) OVER (PARTITION BY d.outcome_epoch, d.pubkey, d.withdrawal_credentials, d.amount, d.signature, d.queued_slot) AS request_slot
        FROM departed AS d
        GLOBAL INNER JOIN candidates AS c
            ON c.pubkey = d.pubkey AND c.withdrawal_credentials = d.withdrawal_credentials
           AND c.amount = d.amount AND c.signature = d.signature
        WHERE if(
            c.block_version IN ('phase0', 'altair', 'bellatrix', 'capella', 'deneb', 'electra', 'fulu'),
            c.slot = d.queued_slot,
            c.slot < d.queued_slot AND c.slot + 32 > d.queued_slot
        )
    ),
    leaving AS (
        SELECT
            *,
            row_number() OVER (PARTITION BY outcome_epoch, pubkey, withdrawal_credentials, amount, signature, slot ORDER BY position_in_block) AS request_number,
            count() OVER (PARTITION BY outcome_epoch, pubkey, withdrawal_credentials, amount, signature, slot) AS request_count
        FROM matched
        WHERE slot = request_slot
    ),
    resolved AS (
        SELECT *
        FROM leaving
        WHERE toInt64(request_number) > toInt64(request_count) - toInt64(entries_before)
          AND toInt64(request_number) <= toInt64(request_count) - toInt64(entries_after)
    ),
    blocks AS (
        SELECT slot, toNullable(toUInt64(execution_payload_block_number)) AS execution_block_number
        FROM {{ index .dep "{{external}}" "canonical_beacon_block" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND slot_start_date_time BETWEEN (SELECT min(slot_start_date_time) FROM resolved) AND (SELECT max(slot_start_date_time) FROM resolved)
          AND slot GLOBAL IN (SELECT slot FROM resolved)
    ),
    indexed AS (
        SELECT pubkey, validator_index
        FROM `{{ .self.database }}`.`dim_validator_pubkey` FINAL
        WHERE pubkey GLOBAL IN (SELECT pubkey FROM resolved)
    ),
    builders AS (
        SELECT epoch_start_date_time, toString(pubkey) AS pubkey
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_builder" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time GLOBAL IN (SELECT outcome_epoch_start_date_time FROM resolved WHERE startsWith(withdrawal_credentials, '0xb0'))
          AND (epoch_start_date_time, toString(pubkey)) GLOBAL IN (
            SELECT outcome_epoch_start_date_time, pubkey FROM resolved WHERE startsWith(withdrawal_credentials, '0xb0')
          )
          AND deposit_epoch < epoch
    ),
    created AS (
        SELECT epoch_start_date_time, `index` AS validator_index
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time GLOBAL IN (SELECT outcome_epoch_start_date_time FROM resolved)
          AND (epoch_start_date_time, `index`) GLOBAL IN (
            SELECT r.outcome_epoch_start_date_time, i.validator_index
            FROM resolved AS r
            GLOBAL INNER JOIN indexed AS i ON i.pubkey = r.pubkey
          )
          AND `index` GLOBAL IN (SELECT validator_index FROM indexed)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt64({{ .task.start }}) + 4294967296 AS version,
    r.slot AS slot,
    r.slot_start_date_time AS slot_start_date_time,
    r.epoch AS epoch,
    r.epoch_start_date_time AS epoch_start_date_time,
    r.block_root AS block_root,
    eb.execution_block_number AS execution_block_number,
    'deposit' AS request_type,
    r.position_in_block AS position_in_block,
    CAST(NULL AS Nullable(String)) AS source_address,
    r.pubkey AS validator_pubkey,
    i.validator_index AS validator_index,
    CAST(NULL AS Nullable(String)) AS target_pubkey,
    CAST(NULL AS Nullable(UInt32)) AS target_validator_index,
    toNullable(r.withdrawal_credentials) AS withdrawal_credentials,
    toNullable(r.deposit_index) AS deposit_index,
    toNullable(r.amount) AS requested_amount,
    if(v.validator_index IS NOT NULL OR (b.pubkey IS NOT NULL AND startsWith(r.withdrawal_credentials, '0xb0')), toNullable(r.amount), CAST(NULL AS Nullable(UInt64))) AS applied_amount,
    if(v.validator_index IS NOT NULL OR (b.pubkey IS NOT NULL AND startsWith(r.withdrawal_credentials, '0xb0')), 'applied', 'rejected') AS status,
    if(v.validator_index IS NOT NULL OR (b.pubkey IS NOT NULL AND startsWith(r.withdrawal_credentials, '0xb0')), '', 'invalid_deposit') AS rejection_reason,
    toNullable(r.outcome_epoch) AS outcome_epoch,
    toNullable(r.outcome_epoch_start_date_time) AS outcome_epoch_start_date_time
FROM resolved AS r
GLOBAL LEFT JOIN blocks AS eb ON eb.slot = r.slot
GLOBAL LEFT JOIN indexed AS i ON i.pubkey = r.pubkey
GLOBAL LEFT JOIN created AS v ON v.validator_index = i.validator_index AND v.epoch_start_date_time = r.outcome_epoch_start_date_time
GLOBAL LEFT JOIN builders AS b ON b.pubkey = r.pubkey AND b.epoch_start_date_time = r.outcome_epoch_start_date_time
SETTINGS join_use_nulls = 1
