---
table: fct_validator_exit_by_entity_daily
type: incremental
interval:
  type: slot
  max: 604800
fill:
  buffer: 3600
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
  - "{{external}}.canonical_beacon_validators"
  - "{{transformation}}.fct_validator_event"
  - "{{transformation}}.dim_validator_attribution"
---
-- Validators that started to exit each day and their stake, by the organisation
-- and operator organisation dim_validator_attribution gives them as of the epoch,
-- 'unknown' without one. Each run rewrites every day it touches, and entities
-- stored for those days that the rewrite no longer produces are written as zero.
--
-- fct_validator_event only holds exits that took effect. A validator starts to
-- exit once, so if a block holds both a signed exit and a request for it, the
-- signed exit counts, which the block processes first. The effective balance is
-- the one in the epoch of the block.
--
-- History starts at Electra on mainnet, when a withdrawal address could first start an
-- exit.
--
-- The model stays an hour behind fct_validator_event (fill.buffer), since an
-- operation whose outcome is read from the next epoch's state can be written there
-- up to one run later.
{{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}
-- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
SELECT throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty');
{{ end }}
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    days AS (
        SELECT toDate(fromUnixTimestamp({{ .bounds.start }})) + number AS day_start_date
        FROM numbers(toUInt64(dateDiff('day', toDate(fromUnixTimestamp({{ .bounds.start }})), toDate(fromUnixTimestamp({{ .bounds.end }}))) + 1))
    ),
    exits AS (
        SELECT
            validator_index,
            argMin(event_type, (slot, event_type = 'exit_request')) AS started_by,
            argMin(epoch, (slot, event_type = 'exit_request')) AS exit_started_epoch,
            argMin(epoch_start_date_time, (slot, event_type = 'exit_request')) AS exit_started_epoch_time,
            toDate(min(slot_start_date_time)) AS day_start_date
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }} FINAL
        WHERE event_type IN ('voluntary_exit', 'exit_request')
          AND slot_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }})))
          AND slot_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY
        GROUP BY validator_index
    ),
    states AS (
        SELECT epoch_start_date_time, `index` AS validator_index, effective_balance
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND (epoch_start_date_time, `index`) GLOBAL IN (SELECT exit_started_epoch_time, validator_index FROM exits)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    organisation,
    operator_organisation,
    toUInt32(countIf(started_by = 'voluntary_exit')) AS voluntary_exit_count,
    toUInt64(sumIf(effective_balance, started_by = 'voluntary_exit')) AS voluntary_exit_effective_balance,
    toUInt32(countIf(started_by = 'exit_request')) AS exit_request_count,
    toUInt64(sumIf(effective_balance, started_by = 'exit_request')) AS exit_request_effective_balance
FROM (
    SELECT
        e.day_start_date AS day_start_date,
        ifNull(va.organisation, 'unknown') AS organisation,
        ifNull(va.operator_organisation, 'unknown') AS operator_organisation,
        e.started_by AS started_by,
        ifNull(s.effective_balance, toUInt64(0)) AS effective_balance
    FROM exits AS e
    GLOBAL LEFT JOIN states AS s ON s.epoch_start_date_time = e.exit_started_epoch_time AND s.validator_index = e.validator_index
    GLOBAL ASOF LEFT JOIN (
        SELECT validator_index, from_epoch, nullIf(organisation, '') AS organisation, nullIf(operator_organisation, '') AS operator_organisation
        FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
        WHERE validator_index GLOBAL IN (SELECT validator_index FROM exits)
    ) AS va
        ON e.validator_index = va.validator_index
        AND e.exit_started_epoch >= va.from_epoch

    UNION ALL

    SELECT o.day_start_date AS day_start_date, o.organisation AS organisation, o.operator_organisation AS operator_organisation, 'none' AS started_by, toUInt64(0) AS effective_balance
    FROM `{{ .self.database }}`.`{{ .self.table }}` AS o FINAL
    WHERE o.day_start_date GLOBAL IN (SELECT day_start_date FROM days)
)
GROUP BY day_start_date, organisation, operator_organisation
SETTINGS join_use_nulls = 1
