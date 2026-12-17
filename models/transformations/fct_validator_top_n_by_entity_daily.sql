---
table: fct_validator_top_n_by_entity_daily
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
  - "{{external}}.canonical_beacon_validators"
  - "{{external}}.canonical_beacon_validators_withdrawal_credentials"
  - "{{transformation}}.dim_node"
---
-- Validators and stake by entity among the top N active, unslashed validators by
-- effective balance, for N of 6,144, 7,168 and 8,192, from one snapshot per day
-- (the last epoch of the day, or the latest epoch for today). Ties in effective
-- balance are broken by a hash of the validator index. Entities are those of
-- dim_node when the day is written. A validator without a label takes the entity
-- that holds at least 90% of the labelled validators at its withdrawal address,
-- else 'unknown'. Each run rewrites every day it touches, unless the day already
-- holds a later snapshot. Keys stored for a rewritten day that the run no longer
-- produces are written as zero, with the day's totals.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    -- One snapshot per day: the last epoch of the day, or the latest epoch so far
    -- for today. A day is only written once that epoch's snapshot is complete:
    -- it holds every validator index from 0 to its highest index, and that highest
    -- index is not below the previous epoch's (validators are never removed). Days
    -- before the interval that are missing from this table (skipped because their
    -- snapshot was incomplete) are retried, up to 7 per run. The version is the
    -- snapshot epoch, so a run that only reaches an earlier epoch of a day cannot
    -- replace a later snapshot.
    retry_days AS (
        SELECT day_start_date
        FROM (
            SELECT ifNull((SELECT min(day_start_date) FROM `{{ .self.database }}`.`{{ .self.table }}`), toDate(0)) + number AS day_start_date
            FROM numbers(toUInt64(greatest(0, dateDiff('day',
                ifNull((SELECT min(day_start_date) FROM `{{ .self.database }}`.`{{ .self.table }}`), toDate(0)),
                toDate(fromUnixTimestamp({{ .bounds.start }}))))))
        )
        WHERE (SELECT count() FROM `{{ .self.database }}`.`{{ .self.table }}`) > 0
          AND day_start_date GLOBAL NOT IN (SELECT DISTINCT day_start_date FROM `{{ .self.database }}`.`{{ .self.table }}`)
        ORDER BY day_start_date
        LIMIT 7
    ),
    day_ends AS (
        SELECT
            toDate(epoch_start_date_time) AS day_start_date,
            max(epoch) AS snapshot_epoch,
            max(epoch_start_date_time) AS snapshot_time
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND `index` = 0
          AND (
            epoch_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
            OR (
                epoch_start_date_time >= toDateTime((SELECT min(day_start_date) FROM retry_days))
                AND epoch_start_date_time < toDateTime((SELECT max(day_start_date) FROM retry_days)) + INTERVAL 1 DAY
                AND toDate(epoch_start_date_time) GLOBAL IN (SELECT day_start_date FROM retry_days)
            )
          )
        GROUP BY day_start_date
    ),
    snapshot_sizes AS (
        SELECT epoch_start_date_time, uniqExact(`index`) AS validators, max(`index`) AS max_index
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time GLOBAL IN (
            SELECT snapshot_time FROM day_ends
            UNION ALL
            SELECT snapshot_time - INTERVAL 384 SECOND FROM day_ends
          )
        GROUP BY epoch_start_date_time
    ),
    stored_epochs AS (
        SELECT day_start_date, max(epoch) AS stored_epoch
        FROM `{{ .self.database }}`.`{{ .self.table }}` FINAL
        WHERE day_start_date GLOBAL IN (SELECT day_start_date FROM day_ends)
        GROUP BY day_start_date
    ),
    snapshots AS (
        SELECT d.day_start_date AS day_start_date, d.snapshot_epoch AS snapshot_epoch, d.snapshot_time AS snapshot_time
        FROM day_ends AS d
        GLOBAL INNER JOIN snapshot_sizes AS c ON c.epoch_start_date_time = d.snapshot_time
        GLOBAL LEFT JOIN snapshot_sizes AS p ON p.epoch_start_date_time = d.snapshot_time - INTERVAL 384 SECOND
        GLOBAL LEFT JOIN stored_epochs AS e ON e.day_start_date = d.day_start_date
        WHERE c.validators = c.max_index + 1
          AND (p.max_index IS NULL OR c.max_index >= p.max_index)
          AND (e.stored_epoch IS NULL OR d.snapshot_epoch >= e.stored_epoch)
    ),
    labels AS (
        SELECT validator_index, source
        FROM {{ index .dep "{{transformation}}" "dim_node" "helpers" "from" }} FINAL
        WHERE source != ''
        LIMIT 1 BY validator_index
    ),
    addresses AS (
        SELECT
            `index` AS validator_index,
            if(
                max(substring(withdrawal_credentials, 1, 4)) IN ('0x01', '0x02'),
                concat('0x', substring(argMax(withdrawal_credentials, withdrawal_credentials), 27, 40)),
                NULL
            ) AS withdrawal_address
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators_withdrawal_credentials" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY `index`
    ),
    address_entities AS (
        SELECT withdrawal_address, argMax(source, validators) AS entity
        FROM (
            SELECT a.withdrawal_address AS withdrawal_address, l.source AS source, count() AS validators
            FROM addresses AS a
            GLOBAL INNER JOIN labels AS l ON l.validator_index = a.validator_index
            WHERE a.withdrawal_address IS NOT NULL
            GROUP BY withdrawal_address, source
        )
        GROUP BY withdrawal_address
        HAVING max(validators) >= 0.9 * sum(validators)
    ),
    entities AS (
        SELECT
            a.validator_index AS validator_index,
            coalesce(l.source, ae.entity, 'unknown') AS entity
        FROM addresses AS a
        GLOBAL LEFT JOIN labels AS l ON l.validator_index = a.validator_index
        GLOBAL LEFT JOIN address_entities AS ae ON ae.withdrawal_address = a.withdrawal_address
    ),
    per_entity AS (
        SELECT
            day_start_date,
            max(epoch) AS epoch,
            max(epoch_start_date_time) AS epoch_start_date_time,
            entity,
            [countIf(validator_rank <= 6144), countIf(validator_rank <= 7168), countIf(validator_rank <= 8192)] AS counts,
            [sumIf(effective_balance, validator_rank <= 6144), sumIf(effective_balance, validator_rank <= 7168), sumIf(effective_balance, validator_rank <= 8192)] AS stakes,
            [minIf(effective_balance, validator_rank <= 6144), minIf(effective_balance, validator_rank <= 7168), minIf(effective_balance, validator_rank <= 8192)] AS minimums,
            toUInt32(count()) AS entity_validator_count,
            toUInt64(sum(effective_balance)) AS entity_effective_balance
        FROM (
            SELECT
                toDate(v.epoch_start_date_time) AS day_start_date,
                v.epoch AS epoch,
                v.epoch_start_date_time AS epoch_start_date_time,
                ifNull(e.entity, 'unknown') AS entity,
                ifNull(v.effective_balance, 0) AS effective_balance,
                row_number() OVER (
                    PARTITION BY toDate(v.epoch_start_date_time)
                    ORDER BY ifNull(v.effective_balance, 0) DESC, cityHash64(v.`index`)
                ) AS validator_rank
            FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} AS v FINAL
            GLOBAL LEFT JOIN entities AS e ON e.validator_index = v.`index`
            WHERE v.meta_network_name = '{{ .env.NETWORK }}'
              AND v.epoch_start_date_time GLOBAL IN (SELECT snapshot_time FROM snapshots)
              AND v.status IN ('active_ongoing', 'active_exiting')
        )
        GROUP BY day_start_date, entity
    ),
    top AS (
        SELECT
            day_start_date,
            epoch,
            epoch_start_date_time,
            toUInt16(top_n) AS top_n,
            entity,
            toUInt32(counts[i]) AS validator_count,
            toUInt64(stakes[i]) AS effective_balance,
            entity_validator_count,
            entity_effective_balance,
            toUInt64(sum(stakes[i]) OVER (PARTITION BY day_start_date, top_n)) AS top_n_effective_balance,
            toUInt64(sum(entity_effective_balance) OVER (PARTITION BY day_start_date, top_n)) AS network_effective_balance,
            toUInt64(min(if(counts[i] > 0, minimums[i], 18446744073709551615)) OVER (PARTITION BY day_start_date, top_n)) AS min_effective_balance
        FROM per_entity
        ARRAY JOIN [6144, 7168, 8192] AS top_n, [1, 2, 3] AS i
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    epoch,
    epoch_start_date_time,
    top_n,
    entity,
    validator_count,
    effective_balance,
    entity_validator_count,
    entity_effective_balance,
    max(top_n_effective_balance) OVER (PARTITION BY day_start_date, top_n) AS top_n_effective_balance,
    max(network_effective_balance) OVER (PARTITION BY day_start_date, top_n) AS network_effective_balance,
    max(min_effective_balance) OVER (PARTITION BY day_start_date, top_n) AS min_effective_balance
FROM (
    SELECT
        day_start_date,
        max(epoch) AS epoch,
        max(epoch_start_date_time) AS epoch_start_date_time,
        top_n,
        entity,
        toUInt32(sum(validator_count)) AS validator_count,
        toUInt64(sum(effective_balance)) AS effective_balance,
        toUInt32(sum(entity_validator_count)) AS entity_validator_count,
        toUInt64(sum(entity_effective_balance)) AS entity_effective_balance,
        toUInt64(max(top_n_effective_balance)) AS top_n_effective_balance,
        toUInt64(max(network_effective_balance)) AS network_effective_balance,
        toUInt64(max(min_effective_balance)) AS min_effective_balance
    FROM (
        SELECT
            day_start_date, epoch, epoch_start_date_time, top_n, entity,
            validator_count, effective_balance, entity_validator_count, entity_effective_balance,
            top_n_effective_balance, network_effective_balance, min_effective_balance
        FROM top
        WHERE validator_count > 0

        UNION ALL

        SELECT
            s.day_start_date AS day_start_date,
            s.snapshot_epoch AS epoch,
            s.snapshot_time AS epoch_start_date_time,
            o.top_n AS top_n,
            o.entity AS entity,
            toUInt32(0) AS validator_count,
            toUInt64(0) AS effective_balance,
            toUInt32(0) AS entity_validator_count,
            toUInt64(0) AS entity_effective_balance,
            toUInt64(0) AS top_n_effective_balance,
            toUInt64(0) AS network_effective_balance,
            toUInt64(0) AS min_effective_balance
        FROM `{{ .self.database }}`.`{{ .self.table }}` AS o FINAL
        GLOBAL INNER JOIN snapshots AS s ON s.day_start_date = o.day_start_date
        WHERE o.day_start_date GLOBAL IN (SELECT day_start_date FROM snapshots)
    )
    GROUP BY day_start_date, top_n, entity
)
SETTINGS join_use_nulls = 1, parallel_distributed_insert_select = 0
