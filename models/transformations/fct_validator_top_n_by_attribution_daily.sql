---
table: fct_validator_top_n_by_attribution_daily
type: incremental
interval:
  type: slot
  max: 604800
limits:
  min: 1746612311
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
-- Validators and stake by attribution (organisation, allocator, operator
-- organisation, operator, principal and custodian) among the top N active,
-- unslashed validators by effective balance, for N of 6,144, 7,168 and 8,192,
-- from the same daily snapshot as fct_validator_stake_by_entity_daily, starting
-- at mainnet's Electra upgrade: before it every effective balance was at most
-- 32 ETH, so the ranking was only the tie-break.
-- Ties in effective balance are broken by a hash of the validator index.
-- Attribution comes from dim_validator_attribution as of the snapshot epoch, and
-- validators without one are 'unknown'. Each run rewrites every day it touches,
-- and keys stored for those days that the rewrite no longer produces are written
-- as zero, with the day's totals. Days the entity table wrote after this table's
-- interval passed them are picked up later, up to 7 per run.
{{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}
-- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
SELECT throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty');
{{ end }}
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
    per_group AS (
        SELECT
            day_start_date,
            max(epoch) AS epoch,
            organisation, allocator, operator_organisation, operator, principal, custodian,
            [countIf(validator_rank <= 6144), countIf(validator_rank <= 7168), countIf(validator_rank <= 8192)] AS counts,
            [sumIf(effective_balance, validator_rank <= 6144), sumIf(effective_balance, validator_rank <= 7168), sumIf(effective_balance, validator_rank <= 8192)] AS stakes,
            [minIf(effective_balance, validator_rank <= 6144), minIf(effective_balance, validator_rank <= 7168), minIf(effective_balance, validator_rank <= 8192)] AS minimums,
            toUInt32(count()) AS group_validator_count,
            toUInt64(sum(effective_balance)) AS group_effective_balance
        FROM (
            SELECT
                toDate(v.epoch_start_date_time) AS day_start_date,
                v.epoch AS epoch,
                ifNull(va.organisation, 'unknown') AS organisation,
                ifNull(va.allocator, 'unknown') AS allocator,
                ifNull(va.operator_organisation, 'unknown') AS operator_organisation,
                ifNull(va.operator, 'unknown') AS operator,
                ifNull(va.principal, 'unknown') AS principal,
                ifNull(va.custodian, 'unknown') AS custodian,
                ifNull(v.effective_balance, 0) AS effective_balance,
                row_number() OVER (
                    PARTITION BY toDate(v.epoch_start_date_time)
                    ORDER BY ifNull(v.effective_balance, 0) DESC, cityHash64(v.`index`)
                ) AS validator_rank
            FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} AS v FINAL
            GLOBAL ASOF LEFT JOIN (
                SELECT
                    validator_index, from_epoch, nullIf(organisation, '') AS organisation, nullIf(allocator, '') AS allocator,
                    nullIf(operator_organisation, '') AS operator_organisation, nullIf(operator, '') AS operator,
                    nullIf(principal, '') AS principal, nullIf(custodian, '') AS custodian
                FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
            ) AS va
                ON v.`index` = va.validator_index
                AND v.epoch >= va.from_epoch
            WHERE v.meta_network_name = '{{ .env.NETWORK }}'
              AND v.epoch_start_date_time GLOBAL IN (SELECT epoch_start_date_time FROM snapshots)
              AND v.status IN ('active_ongoing', 'active_exiting')
        )
        GROUP BY day_start_date, organisation, allocator, operator_organisation, operator, principal, custodian
    ),
    top AS (
        SELECT
            day_start_date,
            epoch,
            toUInt16(top_n) AS top_n,
            organisation, allocator, operator_organisation, operator, principal, custodian,
            toUInt32(counts[i]) AS validator_count,
            toUInt64(stakes[i]) AS effective_balance,
            group_validator_count,
            group_effective_balance,
            toUInt64(sum(stakes[i]) OVER (PARTITION BY day_start_date, top_n)) AS top_n_effective_balance,
            toUInt64(sum(group_effective_balance) OVER (PARTITION BY day_start_date, top_n)) AS network_effective_balance,
            toUInt64(min(if(counts[i] > 0, minimums[i], 18446744073709551615)) OVER (PARTITION BY day_start_date, top_n)) AS min_effective_balance
        FROM per_group
        ARRAY JOIN [6144, 7168, 8192] AS top_n, [1, 2, 3] AS i
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    epoch,
    top_n,
    organisation, allocator, operator_organisation, operator, principal, custodian,
    validator_count,
    effective_balance,
    group_validator_count,
    group_effective_balance,
    max(top_n_effective_balance) OVER (PARTITION BY day_start_date, top_n) AS top_n_effective_balance,
    max(network_effective_balance) OVER (PARTITION BY day_start_date, top_n) AS network_effective_balance,
    max(min_effective_balance) OVER (PARTITION BY day_start_date, top_n) AS min_effective_balance
FROM (
    SELECT
        day_start_date,
        max(epoch) AS epoch,
        top_n,
        organisation, allocator, operator_organisation, operator, principal, custodian,
        toUInt32(sum(validator_count)) AS validator_count,
        toUInt64(sum(effective_balance)) AS effective_balance,
        toUInt32(sum(group_validator_count)) AS group_validator_count,
        toUInt64(sum(group_effective_balance)) AS group_effective_balance,
        toUInt64(max(top_n_effective_balance)) AS top_n_effective_balance,
        toUInt64(max(network_effective_balance)) AS network_effective_balance,
        toUInt64(max(min_effective_balance)) AS min_effective_balance
    FROM (
        SELECT
            day_start_date, epoch, top_n, organisation, allocator, operator_organisation, operator, principal, custodian,
            validator_count, effective_balance, group_validator_count, group_effective_balance,
            top_n_effective_balance, network_effective_balance, min_effective_balance
        FROM top
        WHERE validator_count > 0

        UNION ALL

        SELECT
            s.day_start_date AS day_start_date,
            s.epoch AS epoch,
            o.top_n AS top_n,
            o.organisation AS organisation,
            o.allocator AS allocator,
            o.operator_organisation AS operator_organisation,
            o.operator AS operator,
            o.principal AS principal,
            o.custodian AS custodian,
            toUInt32(0) AS validator_count,
            toUInt64(0) AS effective_balance,
            toUInt32(0) AS group_validator_count,
            toUInt64(0) AS group_effective_balance,
            toUInt64(0) AS top_n_effective_balance,
            toUInt64(0) AS network_effective_balance,
            toUInt64(0) AS min_effective_balance
        FROM `{{ .self.database }}`.`{{ .self.table }}` AS o FINAL
        GLOBAL INNER JOIN snapshots AS s ON s.day_start_date = o.day_start_date
        WHERE o.day_start_date GLOBAL IN (SELECT day_start_date FROM snapshots)
    )
    GROUP BY day_start_date, top_n, organisation, allocator, operator_organisation, operator, principal, custodian
)
SETTINGS join_use_nulls = 1, parallel_distributed_insert_select = 0
