---
table: fct_validator_pq_registration_by_withdrawal_address_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - validator
  - entity
dependencies:
  - "{{transformation}}.int_validator_pq_registration_request"
  - "{{transformation}}.dim_validator"
  - "{{transformation}}.dim_validator_attribution"
---
-- Validators that would be registered with a post-quantum key, and validators that would be consolidated into them at
-- the fork, by withdrawal address and attribution (organisation, allocator, operator organisation, operator, principal
-- and custodian). Validators come from the latest snapshot in dim_validator, with the requests from blocks before it.
--
-- This is our evaluation of the requests the contract logged, not the registrations in the beacon state, and
-- 'registered' means registered by this evaluation. The contract accepts any well-formed call. The consensus layer
-- (process_validator_pq_registration_request in Heze) applies a request only from the withdrawal address of a validator
-- that has not started to exit. A registration must bring a key no other validator has registered. A consolidation must
-- name another validator that is active, not exiting and already registered for itself, and has no sweep threshold. The
-- latest valid request of a validator replaces its earlier ones. At the fork (Izar) a consolidation moves nothing if
-- its target is no longer registered for itself, and otherwise what fits under the target's cap, in the order the
-- sources first made a valid request. The cap is the sweep threshold the target registered if that is 32 to 8192 ETH,
-- and otherwise its current maximum effective balance, and never less than its effective balance.
--
-- The model checks all requests in log order against the validators of the snapshot, as if they were processed at that
-- moment. This is simpler than the specs in these ways:
--   - From Heze on, the beacon chain decides on each request once, when it processes it. Here the outcome can change:
--       - A request it refused can count later: one processed while the validator's deposit was pending or while it had
--         0x00 credentials, or a consolidation processed before its target was active.
--       - A request it accepted is ignored once its validator or target starts to exit, and the validator's valid
--         request before it counts again.
--   - A key stays with the first validator to register it, even after that validator registers another key or asks to
--     be consolidated. It is free once that validator starts to exit, while the spec keeps it reserved.
--   - A consolidation needs a registration of its target before it, and its target to be registered now. The target may
--     have been waiting to be consolidated itself when the request was made.
--   - Effective balances move, not balances, and stake reserved for pending partial withdrawals moves too. The beacon
--     chain's own pending consolidations, which the fork applies first, are left out.
--   - The fork ignores a validator whose latest valid request was processed after the finalized slot. This counts every
--     request before the snapshot.
-- A validator that is not active yet counts once it is, with every earlier request that is valid by then, including any
-- the beacon chain refused.
--
-- planned_effective_balances holds every registered validator that will have more than 32 ETH, also if nothing changes
-- for it, and none of the others, which are most validators. The number and total of those follow from the other
-- columns, so a row is enough to rebuild the group's registered validators after the fork.
--
-- A request for a public key that is no validator is only in int_validator_pq_registration_request. Groups with
-- nothing registered and nothing to consolidate have no row, also if they have ignored requests.
--
-- Attribution comes from the current row of dim_validator_attribution, and validators without one are 'unknown'.
-- Each run rewrites the snapshot's day and no other. Groups stored for that day that the rewrite no longer produces are
-- written with zero registered and zero to consolidate. If the address of the contract is set late, a day whose last
-- run falls inside the backfill of the requests keeps a partial count.
{{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}
-- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
SELECT throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty');
{{ end }}
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    snapshot AS (
        SELECT
            toDate(max(epoch_start_date_time)) AS snapshot_day,
            max(epoch) AS snapshot_epoch,
            max(epoch_start_date_time) AS snapshot_time
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} FINAL
    ),
    requests AS (
        SELECT block_number, log_index, source_address, validator_pubkey, kind, pq_pubkey, target_pubkey, sweep_threshold
        FROM {{ index .dep "{{transformation}}" "int_validator_pq_registration_request" "helpers" "from" }} FINAL
        WHERE block_date_time < (SELECT snapshot_time FROM snapshot)
    ),
    named_validators AS (
        SELECT
            validator_index,
            pubkey,
            ifNull(withdrawal_address, '') AS withdrawal_address,
            credential_type,
            status,
            exit_epoch IS NULL AS is_staying,
            ifNull(effective_balance, 0) AS effective_balance
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} FINAL
        WHERE pubkey GLOBAL IN (SELECT validator_pubkey FROM requests UNION ALL SELECT target_pubkey FROM requests)
    ),
    -- beneficiary_index is the validator that keeps the stake: the validator itself, or the target of a consolidation
    checked AS (
        SELECT
            (r.block_number, r.log_index) AS position,
            r.kind AS kind,
            r.pq_pubkey AS pq_pubkey,
            r.sweep_threshold AS sweep_threshold,
            v.validator_index AS validator_index,
            v.credential_type AS credential_type,
            v.status AS status,
            v.effective_balance AS effective_balance,
            if(r.kind = 'registration', v.validator_index, t.validator_index) AS beneficiary_index,
            v.is_staying AND v.withdrawal_address = r.source_address AS is_authorised,
            is_authorised AND r.kind = 'registration' AS may_register,
            is_authorised AND r.kind = 'consolidation' AND r.sweep_threshold = 0
                AND t.status = 'active_ongoing' AND t.validator_index != v.validator_index AS may_consolidate
        FROM requests AS r
        GLOBAL INNER JOIN named_validators AS v ON v.pubkey = r.validator_pubkey
        GLOBAL LEFT JOIN named_validators AS t ON t.pubkey = r.target_pubkey
    ),
    unique_keys AS (
        SELECT
            *,
            may_register AND validator_index = first_value(validator_index) OVER (PARTITION BY may_register, pq_pubkey ORDER BY position) AS is_registration
        FROM checked
    ),
    validated AS (
        SELECT
            *,
            is_registration OR (
                may_consolidate
                AND countIf(is_registration) OVER (PARTITION BY beneficiary_index ORDER BY position ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) > 0
            ) AS is_valid
        FROM unique_keys
    ),
    -- One row per validator with its latest valid request, whose kind is empty if it has none
    latest AS (
        SELECT
            validator_index,
            effective_balance,
            status = 'active_ongoing' AS is_active,
            toString(argMaxIf(kind, position, is_valid)) AS latest_kind,
            if(latest_kind = 'consolidation', argMaxIf(beneficiary_index, position, is_valid), validator_index) AS latest_beneficiary_index,
            argMaxIf(sweep_threshold, position, is_valid) AS latest_sweep_threshold,
            greatest(
                effective_balance,
                toUInt64(1000000000) * multiIf(latest_sweep_threshold BETWEEN 32 AND 8192, latest_sweep_threshold, credential_type = '0x02', 2048, 32)
            ) AS cap,
            minIf(position, is_valid) AS first_position,
            countIf(NOT is_valid) AS invalid_count
        FROM validated
        GROUP BY validator_index, credential_type, status, effective_balance
    ),
    beneficiaries AS (
        SELECT
            *,
            latest_kind = 'consolidation' AND is_active AS is_source,
            countIf(latest_kind = 'registration') OVER beneficiary > 0 AS is_beneficiary_registered,
            sumIf(cap - effective_balance, latest_kind = 'registration') OVER beneficiary AS room,
            sumIf(effective_balance, latest_kind = 'consolidation' AND is_active) OVER beneficiary AS incoming,
            sumIf(effective_balance, latest_kind = 'consolidation' AND is_active)
                OVER (PARTITION BY latest_beneficiary_index ORDER BY first_position ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS incoming_so_far
        FROM latest
        WINDOW beneficiary AS (PARTITION BY latest_beneficiary_index)
    ),
    outcomes AS (
        SELECT
            validator_index,
            latest_kind = 'registration' AND is_active AS is_registered,
            is_source AND is_beneficiary_registered AS is_consolidating,
            if(is_consolidating, least(incoming_so_far, room) - least(incoming_so_far - effective_balance, room), 0) AS moved,
            if(is_registered, least(incoming, room), 0) AS received,
            invalid_count + (latest_kind = 'consolidation' AND NOT is_beneficiary_registered) AS ignored_count
        FROM beneficiaries
    ),
    entries AS (
        SELECT
            ifNull(v.withdrawal_address, '') AS withdrawal_address,
            tuple(
                ifNull(nullIf(a.organisation, ''), 'unknown'),
                ifNull(nullIf(a.allocator, ''), 'unknown'),
                ifNull(nullIf(a.operator_organisation, ''), 'unknown'),
                ifNull(nullIf(a.operator, ''), 'unknown'),
                ifNull(nullIf(a.principal, ''), 'unknown'),
                ifNull(nullIf(a.custodian, ''), 'unknown')
            ) AS roles,
            false AS is_stored,
            v.status IN ('active_ongoing', 'active_exiting') AS is_active,
            ifNull(v.effective_balance, 0) AS gwei,
            o.is_registered AS is_registered,
            o.is_consolidating AS is_consolidating,
            o.moved AS moved,
            o.received AS received,
            o.ignored_count AS ignored_count
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} AS v FINAL
        GLOBAL LEFT JOIN outcomes AS o ON o.validator_index = v.validator_index
        GLOBAL LEFT JOIN (
            SELECT validator_index, organisation, allocator, operator_organisation, operator, principal, custodian
            FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
            WHERE to_epoch IS NULL
        ) AS a ON a.validator_index = v.validator_index

        UNION ALL

        SELECT
            withdrawal_address,
            tuple(toString(organisation), toString(allocator), toString(operator_organisation), operator, toString(principal), toString(custodian)) AS roles,
            true AS is_stored,
            false AS is_active,
            0 AS gwei,
            false AS is_registered,
            false AS is_consolidating,
            0 AS moved,
            0 AS received,
            0 AS ignored_count
        FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
        WHERE day_start_date = (SELECT snapshot_day FROM snapshot)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    (SELECT snapshot_day FROM snapshot) AS day_start_date,
    (SELECT snapshot_epoch FROM snapshot) AS epoch,
    (SELECT snapshot_time FROM snapshot) AS epoch_start_date_time,
    withdrawal_address,
    roles.1 AS organisation,
    roles.2 AS allocator,
    roles.3 AS operator_organisation,
    roles.4 AS operator,
    roles.5 AS principal,
    roles.6 AS custodian,
    toUInt32(countIf(is_active)) AS active_validator_count,
    toUInt64(sumIf(gwei, is_active)) AS active_effective_balance,
    toUInt32(countIf(is_registered)) AS registered_validator_count,
    toUInt64(sumIf(gwei, is_registered)) AS registered_effective_balance,
    toUInt32(countIf(is_consolidating)) AS consolidation_source_count,
    toUInt64(sumIf(gwei, is_consolidating)) AS consolidation_source_effective_balance,
    toUInt64(sum(moved)) AS consolidation_moved_effective_balance,
    toUInt64(sum(received)) AS consolidation_target_effective_balance,
    toUInt32(sum(ignored_count)) AS ignored_request_count,
    arrayReverseSort(groupArrayIf(toUInt64(gwei + received), is_registered AND gwei + received > 32000000000)) AS planned_effective_balances
FROM entries
GROUP BY withdrawal_address, roles
HAVING countIf(is_registered OR is_consolidating OR is_stored) > 0
SETTINGS join_use_nulls = 0, parallel_distributed_insert_select = 0
