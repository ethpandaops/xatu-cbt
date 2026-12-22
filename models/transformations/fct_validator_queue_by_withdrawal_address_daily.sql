---
table: fct_validator_queue_by_withdrawal_address_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - validator
  - queue
  - entity
dependencies:
  - "{{transformation}}.dim_validator"
  - "{{transformation}}.dim_validator_attribution"
  - "{{external}}.canonical_beacon_validators"
  - "{{external}}.canonical_beacon_state_pending_consolidation"
  - "{{external}}.canonical_beacon_state_pending_deposit"
---
-- Stake waiting to exit, consolidate or be deposited, by withdrawal address and
-- attribution (organisation, allocator, operator organisation, operator, principal
-- and custodian). Validators come from the latest snapshot in dim_validator and the
-- pending queues from the same epoch, so the rows of a day add up to that epoch's
-- queues.
--
-- The source of a queued consolidation is also exiting, so it counts as a source
-- and not as an exit. Once it has exited it stays in the queue until it is
-- withdrawable, and only then does its stake reach the target. A slashed source
-- moves nothing.
--
-- Cannon writes the queues and the validators separately, and an empty queue has no
-- rows to show it was read. So, as in fct_validator_consolidation_by_entity_daily, the
-- newest epoch is never used: nothing is written until the validators are past the
-- snapshot, and the next run tries again.
--
-- Attribution comes from the current row of dim_validator_attribution, and
-- validators without one are 'unknown'. A pending deposit whose pubkey has no
-- validator yet takes each role that every active validator at its withdrawal
-- address shares, and 'unknown' for the others.
--
-- Each run rewrites the snapshot's day. Groups stored for that day that the rewrite
-- no longer produces are written as zero.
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
    consolidations AS (
        SELECT source_index, target_index
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_pending_consolidation" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time = (SELECT snapshot_time FROM snapshot)
    ),
    deposits AS (
        SELECT
            pubkey,
            if(substring(toString(withdrawal_credentials), 1, 4) IN ('0x01', '0x02'), concat('0x', substring(toString(withdrawal_credentials), 27, 40)), '') AS credentials_address,
            toUInt64(amount) AS amount
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_pending_deposit" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time = (SELECT snapshot_time FROM snapshot)
    ),
    -- Every validator a queue entry names, or that shares a withdrawal address with a pending deposit
    validators AS (
        SELECT
            validator_index,
            pubkey,
            ifNull(withdrawal_address, '') AS withdrawal_address,
            status,
            slashed,
            ifNull(effective_balance, 0) AS effective_balance,
            validator_index GLOBAL IN (SELECT source_index FROM consolidations) AS is_source
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} FINAL
        WHERE status = 'active_exiting'
           OR validator_index GLOBAL IN (SELECT source_index FROM consolidations UNION ALL SELECT target_index FROM consolidations)
           OR pubkey GLOBAL IN (SELECT pubkey FROM deposits)
           OR withdrawal_address GLOBAL IN (SELECT credentials_address FROM deposits WHERE credentials_address != '')
    ),
    attributed AS (
        SELECT
            v.validator_index AS validator_index,
            v.pubkey AS pubkey,
            v.withdrawal_address AS withdrawal_address,
            v.status AS status,
            v.slashed AS slashed,
            v.effective_balance AS effective_balance,
            v.is_source AS is_source,
            tuple(
                ifNull(nullIf(a.organisation, ''), 'unknown'),
                ifNull(nullIf(a.allocator, ''), 'unknown'),
                ifNull(nullIf(a.operator_organisation, ''), 'unknown'),
                ifNull(nullIf(a.operator, ''), 'unknown'),
                ifNull(nullIf(a.principal, ''), 'unknown'),
                ifNull(nullIf(a.custodian, ''), 'unknown')
            ) AS roles
        FROM validators AS v
        GLOBAL LEFT JOIN (
            SELECT validator_index, organisation, allocator, operator_organisation, operator, principal, custodian
            FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
            WHERE to_epoch IS NULL
              AND validator_index GLOBAL IN (SELECT validator_index FROM validators)
        ) AS a ON a.validator_index = v.validator_index
    ),
    address_roles AS (
        SELECT
            withdrawal_address,
            tuple(
                if(uniqExact(roles.1) = 1, any(roles.1), 'unknown'),
                if(uniqExact(roles.2) = 1, any(roles.2), 'unknown'),
                if(uniqExact(roles.3) = 1, any(roles.3), 'unknown'),
                if(uniqExact(roles.4) = 1, any(roles.4), 'unknown'),
                if(uniqExact(roles.5) = 1, any(roles.5), 'unknown'),
                if(uniqExact(roles.6) = 1, any(roles.6), 'unknown')
            ) AS roles
        FROM attributed
        WHERE withdrawal_address != ''
          AND status IN ('active_ongoing', 'active_exiting')
        GROUP BY withdrawal_address
    ),
    entries AS (
        SELECT withdrawal_address, roles, 'exit' AS kind, effective_balance AS gwei, true AS is_active
        FROM attributed
        WHERE status = 'active_exiting'
          AND NOT is_source

        UNION ALL

        SELECT withdrawal_address, roles, 'consolidation_source' AS kind, effective_balance AS gwei, status IN ('active_ongoing', 'active_exiting') AS is_active
        FROM attributed
        WHERE is_source

        UNION ALL

        SELECT t.withdrawal_address AS withdrawal_address, t.roles AS roles, 'consolidation_target' AS kind, if(s.slashed, 0, s.effective_balance) AS gwei, true AS is_active
        FROM consolidations AS c
        GLOBAL INNER JOIN attributed AS t ON t.validator_index = c.target_index
        GLOBAL INNER JOIN attributed AS s ON s.validator_index = c.source_index

        UNION ALL

        SELECT v.withdrawal_address AS withdrawal_address, v.roles AS roles, 'deposit' AS kind, d.amount AS gwei, true AS is_active
        FROM deposits AS d
        GLOBAL INNER JOIN attributed AS v ON v.pubkey = d.pubkey

        UNION ALL

        SELECT
            d.credentials_address AS withdrawal_address,
            if(r.withdrawal_address IS NULL, tuple('unknown', 'unknown', 'unknown', 'unknown', 'unknown', 'unknown'), r.roles) AS roles,
            'deposit' AS kind,
            d.amount AS gwei,
            true AS is_active
        FROM (SELECT * FROM deposits WHERE pubkey GLOBAL NOT IN (SELECT pubkey FROM attributed)) AS d
        GLOBAL LEFT JOIN (SELECT toNullable(withdrawal_address) AS withdrawal_address, roles FROM address_roles) AS r ON r.withdrawal_address = d.credentials_address

        UNION ALL

        SELECT
            withdrawal_address,
            tuple(toString(organisation), toString(allocator), toString(operator_organisation), operator, toString(principal), toString(custodian)) AS roles,
            'none' AS kind,
            toUInt64(0) AS gwei,
            false AS is_active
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
    toUInt32(countIf(kind = 'exit')) AS exit_count,
    toUInt64(sumIf(gwei, kind = 'exit')) AS exit_effective_balance,
    arrayReverseSort(groupArrayIf(toUInt64(gwei), kind = 'exit' AND gwei >= 512000000000)) AS exit_large_effective_balances,
    toUInt32(countIf(kind = 'consolidation_source')) AS consolidation_source_count,
    toUInt64(sumIf(gwei, kind = 'consolidation_source')) AS consolidation_source_effective_balance,
    toUInt32(countIf(kind = 'consolidation_source' AND is_active)) AS active_consolidation_source_count,
    toUInt64(sumIf(gwei, kind = 'consolidation_source' AND is_active)) AS active_consolidation_source_effective_balance,
    toUInt32(countIf(kind = 'consolidation_target')) AS consolidation_target_count,
    toUInt64(sumIf(gwei, kind = 'consolidation_target')) AS consolidation_target_effective_balance,
    toUInt32(countIf(kind = 'deposit')) AS deposit_count,
    toUInt64(sumIf(gwei, kind = 'deposit')) AS deposit_amount
FROM entries
WHERE (
    SELECT count()
    FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }}
    WHERE meta_network_name = '{{ .env.NETWORK }}'
      AND `index` = 0
      AND epoch_start_date_time > (SELECT snapshot_time FROM snapshot)
      AND epoch_start_date_time <= (SELECT snapshot_time FROM snapshot) + INTERVAL 1 DAY
) > 0
GROUP BY withdrawal_address, roles
SETTINGS join_use_nulls = 0, parallel_distributed_insert_select = 0
