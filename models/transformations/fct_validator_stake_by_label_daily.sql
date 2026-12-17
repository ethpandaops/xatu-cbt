---
table: fct_validator_stake_by_label_daily
type: incremental
interval:
  type: slot
  max: 604800
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - validator
  - entity
dependencies:
  - "{{transformation}}.fct_validator_stake_by_entity_daily"
  - "{{external}}.canonical_beacon_validators"
  - "{{transformation}}.dim_validator_attribution"
---
-- Active validators and stake per label of each attribution role, from the same daily snapshot as
-- fct_validator_stake_by_entity_daily, so every role's rows of a day sum to that table's day. A validator without a
-- label for a role counts as 'unknown'. A validator's principal is its organisation unless Stakalytics names another,
-- and its custodian is its principal unless Stakalytics names another. Each run rewrites every day it touches, and keys
-- stored for those days that the rewrite no longer produces are written as zero. Days the entity table wrote after
-- this table's interval passed them are picked up later, up to 7 per run.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    snapshots AS (
        SELECT day_start_date, max(epoch) AS epoch, max(epoch_start_date_time) AS epoch_start_date_time
        FROM {{ index .dep "{{transformation}}" "fct_validator_stake_by_entity_daily" "helpers" "from" }} FINAL
        WHERE day_start_date BETWEEN toDate(fromUnixTimestamp({{ .bounds.start }})) AND toDate(fromUnixTimestamp({{ .bounds.end }}))
            OR day_start_date GLOBAL IN (
                SELECT DISTINCT day_start_date
                FROM {{ index .dep "{{transformation}}" "fct_validator_stake_by_entity_daily" "helpers" "from" }}
                WHERE (SELECT count() FROM `{{ .self.database }}`.`{{ .self.table }}`) > 0
                  AND day_start_date >= (SELECT min(day_start_date) FROM `{{ .self.database }}`.`{{ .self.table }}`)
                  AND day_start_date < toDate(fromUnixTimestamp({{ .bounds.start }}))
                  AND day_start_date GLOBAL NOT IN (SELECT DISTINCT day_start_date FROM `{{ .self.database }}`.`{{ .self.table }}`)
                ORDER BY day_start_date
                LIMIT 7
            )
        GROUP BY day_start_date
    ),
    validators AS (
        SELECT
            toDate(v.epoch_start_date_time) AS day_start_date,
            v.epoch AS epoch,
            v.`index` AS validator_index,
            ifNull(v.effective_balance, 0) AS effective_balance
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} AS v FINAL
        WHERE v.meta_network_name = '{{ .env.NETWORK }}'
          AND v.epoch_start_date_time GLOBAL IN (SELECT epoch_start_date_time FROM snapshots)
          AND v.status IN ('active_ongoing', 'active_exiting', 'active_slashed')
    ),
    labelled AS (
        SELECT
            v.day_start_date AS day_start_date,
            v.epoch AS epoch,
            v.effective_balance AS effective_balance,
            [
                ifNull(va.organisation, 'unknown'),
                ifNull(va.allocator, 'unknown'),
                ifNull(va.operator_organisation, 'unknown'),
                ifNull(va.operator, 'unknown'),
                coalesce(va.principal, va.organisation, 'unknown'),
                coalesce(va.custodian, va.principal, va.organisation, 'unknown')
            ] AS labels
        FROM validators AS v
        GLOBAL ASOF LEFT JOIN (
            SELECT
                validator_index, from_epoch, nullIf(organisation, '') AS organisation, nullIf(allocator, '') AS allocator,
                nullIf(operator_organisation, '') AS operator_organisation, nullIf(operator, '') AS operator,
                nullIf(principal, '') AS principal, nullIf(custodian, '') AS custodian
            FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
            -- Fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
            WHERE throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty') = 0
        ) AS va
            ON v.validator_index = va.validator_index
            AND v.epoch >= va.from_epoch
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    max(epoch) AS epoch,
    role,
    label,
    toUInt32(sum(validators)) AS active_validator_count,
    toUInt64(sum(effective_balance)) AS active_effective_balance
FROM (
    SELECT day_start_date, epoch, role, label, count() AS validators, sum(effective_balance) AS effective_balance
    FROM labelled
    ARRAY JOIN
        ['organisation', 'allocator', 'operator_organisation', 'operator', 'principal', 'custodian'] AS role,
        labels AS label
    GROUP BY day_start_date, epoch, role, label

    UNION ALL

    SELECT s.day_start_date AS day_start_date, s.epoch AS epoch, o.role AS role, o.label AS label, 0 AS validators, 0 AS effective_balance
    FROM `{{ .self.database }}`.`{{ .self.table }}` AS o FINAL
    GLOBAL INNER JOIN snapshots AS s ON s.day_start_date = o.day_start_date
)
GROUP BY day_start_date, role, label
SETTINGS join_use_nulls = 1, parallel_distributed_insert_select = 0
