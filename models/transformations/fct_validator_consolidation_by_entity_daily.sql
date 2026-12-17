---
table: fct_validator_consolidation_by_entity_daily
type: incremental
interval:
  type: slot
  max: 604800
fill:
  buffer: 3600
schedules:
  forwardfill: "@every 1h"
  backfill: "@every 30s"
tags:
  - daily
  - validator
  - consolidation
  - entity
dependencies:
  - "{{external}}.canonical_beacon_validators"
  - "{{external}}.canonical_beacon_validators_withdrawal_credentials"
  - "{{external}}.canonical_beacon_state_pending_consolidation"
  - "{{transformation}}.fct_validator_event"
  - "{{transformation}}.dim_validator_attribution"
---
-- Stake each entity moved onto compounding (0x02) credentials each day, credited
-- to the entity of the validator the stake left (its dim_validator_attribution
-- organisation and operator organisation as of the epoch of the move, 'unknown'
-- without one), so stake consolidated into a validator attributed otherwise
-- still counts for the entity it came from. Each run rewrites every day
-- it touches, and entities stored for those days that the rewrite no longer
-- produces are written as zero.
--
-- Consolidations count on the day the queue processed them, as in
-- fct_validator_consolidation_daily, with the source's effective balance just
-- before processing (nothing for a slashed source), so each day's entities add up
-- to its processed_count and processed_effective_balance there. A source cannot
-- change its credentials once queued and credentials only rise, so its highest
-- credential type is the one it consolidated with: 0x01 sources moved stake onto
-- 0x02, 0x02 sources merged stake already on it. Switches to compounding count on
-- the day of their block, with the validator's effective balance in that epoch.
--
-- The model stays an hour behind fct_validator_event (fill.buffer) for switches,
-- and ignores the newest snapshot read, as Cannon writes the queue and validator
-- tables separately.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    days AS (
        SELECT toDate(fromUnixTimestamp({{ .bounds.start }})) + number AS day_start_date
        FROM numbers(toUInt64(dateDiff('day', toDate(fromUnixTimestamp({{ .bounds.start }})), toDate(fromUnixTimestamp({{ .bounds.end }}))) + 1))
    ),
    window_epochs AS (
        SELECT DISTINCT epoch
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }}
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND `index` = 0
          AND epoch_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }}))) - INTERVAL 384 SECOND
          AND epoch_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY + INTERVAL 768 SECOND
    ),
    epochs AS (
        SELECT epoch
        FROM window_epochs
        WHERE epoch < (SELECT max(epoch) FROM window_epochs)
    ),
    pairs AS (
        SELECT source_index, target_index, min(epoch) AS first_epoch, max(epoch) AS last_epoch
        FROM {{ index .dep "{{external}}" "canonical_beacon_state_pending_consolidation" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND epoch_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }}))) - INTERVAL 384 SECOND
          AND epoch_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY + INTERVAL 768 SECOND
          AND epoch GLOBAL IN (SELECT epoch FROM epochs)
        GROUP BY source_index, target_index
    ),
    processed AS (
        SELECT source_index, last_epoch + 1 AS epoch
        FROM pairs
        WHERE last_epoch + 1 GLOBAL IN (SELECT epoch FROM epochs)
          AND toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + (last_epoch + 1) * 384)) GLOBAL IN (SELECT day_start_date FROM days)
    ),
    processed_states AS (
        SELECT epoch, `index` AS source_index, effective_balance, slashed
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND (epoch_start_date_time, `index`) GLOBAL IN (
            SELECT fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + (epoch - 1) * 384), source_index FROM processed
          )
    ),
    source_types AS (
        SELECT `index` AS validator_index, max(substring(withdrawal_credentials, 1, 4)) AS credential_type
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators_withdrawal_credentials" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND `index` GLOBAL IN (SELECT source_index FROM processed)
        GROUP BY `index`
    ),
    switches AS (
        SELECT validator_index, epoch, epoch_start_date_time, toDate(slot_start_date_time) AS day_start_date
        FROM {{ index .dep "{{transformation}}" "fct_validator_event" "helpers" "from" }} FINAL
        WHERE event_type = 'switch_to_compounding'
          AND slot_start_date_time >= toDateTime(toDate(fromUnixTimestamp({{ .bounds.start }})))
          AND slot_start_date_time < toDateTime(toDate(fromUnixTimestamp({{ .bounds.end }}))) + INTERVAL 1 DAY
    ),
    switch_states AS (
        SELECT epoch_start_date_time, `index` AS validator_index, effective_balance
        FROM {{ index .dep "{{external}}" "canonical_beacon_validators" "helpers" "from" }} FINAL
        WHERE meta_network_name = '{{ .env.NETWORK }}'
          AND (epoch_start_date_time, `index`) GLOBAL IN (SELECT epoch_start_date_time, validator_index FROM switches)
    ),
    moves AS (
        SELECT
            toDate(fromUnixTimestamp({{ .env.GENESIS_TIMESTAMP }} + p.epoch * 384)) AS day_start_date,
            p.epoch AS epoch,
            p.source_index AS validator_index,
            if(t.credential_type = '0x02', 'merged', 'consolidated') AS kind,
            if(ifNull(s.slashed, false), toUInt64(0), ifNull(s.effective_balance, toUInt64(0))) AS effective_balance
        FROM processed AS p
        GLOBAL LEFT JOIN processed_states AS s ON s.epoch = p.epoch - 1 AND s.source_index = p.source_index
        GLOBAL LEFT JOIN source_types AS t ON t.validator_index = p.source_index

        UNION ALL

        SELECT
            w.day_start_date AS day_start_date,
            w.epoch AS epoch,
            w.validator_index AS validator_index,
            'switched' AS kind,
            ifNull(ws.effective_balance, toUInt64(0)) AS effective_balance
        FROM switches AS w
        GLOBAL LEFT JOIN switch_states AS ws ON ws.epoch_start_date_time = w.epoch_start_date_time AND ws.validator_index = w.validator_index
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    day_start_date,
    organisation,
    operator_organisation,
    toUInt32(countIf(kind = 'consolidated')) AS consolidated_count,
    toUInt64(sumIf(effective_balance, kind = 'consolidated')) AS consolidated_effective_balance,
    toUInt32(countIf(kind = 'merged')) AS merged_count,
    toUInt64(sumIf(effective_balance, kind = 'merged')) AS merged_effective_balance,
    toUInt32(countIf(kind = 'switched')) AS switched_count,
    toUInt64(sumIf(effective_balance, kind = 'switched')) AS switched_effective_balance
FROM (
    SELECT
        m.day_start_date AS day_start_date,
        ifNull(va.organisation, 'unknown') AS organisation,
        ifNull(va.operator_organisation, 'unknown') AS operator_organisation,
        m.kind AS kind,
        m.effective_balance AS effective_balance
    FROM moves AS m
    GLOBAL ASOF LEFT JOIN (
        SELECT validator_index, from_epoch, nullIf(organisation, '') AS organisation, nullIf(operator_organisation, '') AS operator_organisation
        FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
        -- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
        {{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}WHERE throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty') = 0
            AND {{ else }}WHERE {{ end }}validator_index GLOBAL IN (SELECT validator_index FROM moves)
    ) AS va
        ON m.validator_index = va.validator_index
        AND m.epoch >= va.from_epoch
    WHERE m.day_start_date GLOBAL IN (SELECT day_start_date FROM days)

    UNION ALL

    SELECT o.day_start_date AS day_start_date, o.organisation AS organisation, o.operator_organisation AS operator_organisation, 'none' AS kind, toUInt64(0) AS effective_balance
    FROM `{{ .self.database }}`.`{{ .self.table }}` AS o FINAL
    WHERE o.day_start_date GLOBAL IN (SELECT day_start_date FROM days)
)
GROUP BY day_start_date, organisation, operator_organisation
SETTINGS join_use_nulls = 1
