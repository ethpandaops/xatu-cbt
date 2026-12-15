---
table: fct_validator_stake_by_withdrawal_address_daily
type: scheduled
schedule: "@every 1h"
tags:
  - daily
  - validator
  - entity
dependencies:
  - "{{transformation}}.dim_validator"
  - "{{transformation}}.dim_validator_attribution"
---
-- Active, unslashed 0x01 and 0x02 stake by withdrawal address and attribution
-- (organisation, allocator, operator organisation, operator, principal and
-- custodian), from the latest validator snapshot in dim_validator, for each such
-- group holding at least 64 ETH. Attribution comes from the
-- current row of dim_validator_attribution, and validators without one are
-- 'unknown'. Each run rewrites the snapshot's day. Groups stored for that day
-- that the rewrite no longer produces are written as zero.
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
    attribution AS (
        SELECT
            validator_index, nullIf(organisation, '') AS organisation, nullIf(allocator, '') AS allocator,
            nullIf(operator_organisation, '') AS operator_organisation, nullIf(operator, '') AS operator,
            nullIf(principal, '') AS principal, nullIf(custodian, '') AS custodian
        FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
        WHERE to_epoch IS NULL
    ),
    active AS (
        SELECT
            v.withdrawal_address AS withdrawal_address,
            ifNull(a.organisation, 'unknown') AS organisation,
            ifNull(a.allocator, 'unknown') AS allocator,
            ifNull(a.operator_organisation, 'unknown') AS operator_organisation,
            ifNull(a.operator, 'unknown') AS operator,
            ifNull(a.principal, 'unknown') AS principal,
            ifNull(a.custodian, 'unknown') AS custodian,
            ifNull(v.effective_balance, 0) AS validator_effective_balance,
            v.credential_type AS validator_credential_type
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} AS v FINAL
        GLOBAL LEFT JOIN attribution AS a ON a.validator_index = v.validator_index
        WHERE v.credential_type IN ('0x01', '0x02')
          AND v.withdrawal_address IS NOT NULL
          AND v.status IN ('active_ongoing', 'active_exiting')
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    (SELECT snapshot_day FROM snapshot) AS day_start_date,
    (SELECT snapshot_epoch FROM snapshot) AS epoch,
    (SELECT snapshot_time FROM snapshot) AS epoch_start_date_time,
    withdrawal_address,
    organisation, allocator, operator_organisation, operator, principal, custodian,
    toUInt32(sum(validator_count)) AS validator_count,
    toUInt64(sum(effective_balance)) AS effective_balance,
    toUInt32(sum(compounding_validator_count)) AS compounding_validator_count,
    toUInt64(sum(compounding_effective_balance)) AS compounding_effective_balance,
    arrayReverseSort(arrayFlatten(groupArray(large_effective_balances))) AS large_effective_balances
FROM (
    SELECT
        withdrawal_address,
        organisation, allocator, operator_organisation, operator, principal, custodian,
        count() AS validator_count,
        sum(validator_effective_balance) AS effective_balance,
        countIf(validator_credential_type = '0x02') AS compounding_validator_count,
        sumIf(validator_effective_balance, validator_credential_type = '0x02') AS compounding_effective_balance,
        groupArrayIf(validator_effective_balance, validator_effective_balance >= 512000000000) AS large_effective_balances
    FROM active
    GROUP BY withdrawal_address, organisation, allocator, operator_organisation, operator, principal, custodian
    HAVING sum(validator_effective_balance) >= 64000000000

    UNION ALL

    SELECT
        withdrawal_address,
        organisation, allocator, operator_organisation, operator, principal, custodian,
        0 AS validator_count,
        0 AS effective_balance,
        0 AS compounding_validator_count,
        0 AS compounding_effective_balance,
        [] AS large_effective_balances
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date = (SELECT snapshot_day FROM snapshot)
)
GROUP BY withdrawal_address, organisation, allocator, operator_organisation, operator, principal, custodian
SETTINGS join_use_nulls = 1, parallel_distributed_insert_select = 0
