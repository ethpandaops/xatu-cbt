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
  - "{{transformation}}.dim_node"
---
-- Active, unslashed 0x01 and 0x02 stake by withdrawal address and entity, from the
-- latest validator snapshot in dim_validator, for each address and entity that
-- holds at least 64 ETH. Entities are those of dim_node. A validator without a
-- label takes the entity that holds at least 90% of the labelled validators at
-- its withdrawal address, else 'unknown'. Each run rewrites the snapshot's day.
-- Pairs stored for that day that the rewrite no longer produces are written as
-- zero.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    snapshot AS (
        SELECT
            toDate(max(epoch_start_date_time)) AS snapshot_day,
            max(epoch) AS snapshot_epoch,
            max(epoch_start_date_time) AS snapshot_time
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} FINAL
    ),
    validators AS (
        SELECT validator_index, ifNull(effective_balance, 0) AS effective_balance, credential_type, withdrawal_address, status
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} FINAL
        WHERE credential_type IN ('0x01', '0x02')
          AND withdrawal_address IS NOT NULL
    ),
    labels AS (
        SELECT validator_index, source
        FROM {{ index .dep "{{transformation}}" "dim_node" "helpers" "from" }} FINAL
        WHERE source != ''
    ),
    address_entities AS (
        SELECT withdrawal_address, argMax(source, validators) AS entity
        FROM (
            SELECT v.withdrawal_address AS withdrawal_address, l.source AS source, count() AS validators
            FROM validators AS v
            GLOBAL INNER JOIN labels AS l ON l.validator_index = v.validator_index
            GROUP BY withdrawal_address, source
        )
        GROUP BY withdrawal_address
        HAVING max(validators) >= 0.9 * sum(validators)
    ),
    active AS (
        SELECT
            v.withdrawal_address AS withdrawal_address,
            coalesce(l.source, ae.entity, 'unknown') AS entity,
            v.effective_balance AS validator_effective_balance,
            v.credential_type AS validator_credential_type
        FROM validators AS v
        GLOBAL LEFT JOIN labels AS l ON l.validator_index = v.validator_index
        GLOBAL LEFT JOIN address_entities AS ae ON ae.withdrawal_address = v.withdrawal_address
        WHERE v.status IN ('active_ongoing', 'active_exiting')
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    (SELECT snapshot_day FROM snapshot) AS day_start_date,
    (SELECT snapshot_epoch FROM snapshot) AS epoch,
    (SELECT snapshot_time FROM snapshot) AS epoch_start_date_time,
    withdrawal_address,
    entity,
    toUInt32(sum(validator_count)) AS validator_count,
    toUInt64(sum(effective_balance)) AS effective_balance,
    toUInt32(sum(compounding_validator_count)) AS compounding_validator_count,
    toUInt64(sum(compounding_effective_balance)) AS compounding_effective_balance,
    arrayReverseSort(arrayFlatten(groupArray(large_effective_balances))) AS large_effective_balances
FROM (
    SELECT
        withdrawal_address,
        entity,
        count() AS validator_count,
        sum(validator_effective_balance) AS effective_balance,
        countIf(validator_credential_type = '0x02') AS compounding_validator_count,
        sumIf(validator_effective_balance, validator_credential_type = '0x02') AS compounding_effective_balance,
        groupArrayIf(validator_effective_balance, validator_effective_balance >= 512000000000) AS large_effective_balances
    FROM active
    GROUP BY withdrawal_address, entity
    HAVING sum(validator_effective_balance) >= 64000000000

    UNION ALL

    SELECT
        withdrawal_address,
        entity,
        0 AS validator_count,
        0 AS effective_balance,
        0 AS compounding_validator_count,
        0 AS compounding_effective_balance,
        [] AS large_effective_balances
    FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
    WHERE day_start_date = (SELECT snapshot_day FROM snapshot)
)
GROUP BY withdrawal_address, entity
SETTINGS join_use_nulls = 1, parallel_distributed_insert_select = 0
