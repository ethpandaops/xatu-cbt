---
table: fct_block_proposer_by_entity
type: incremental
interval:
  type: slot
  max: 50000
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 1m"
tags:
  - slot
  - block
  - proposer
  - canonical
  - entity
dependencies:
  - "{{transformation}}.fct_block_proposer"
  - "{{transformation}}.dim_validator_attribution"
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    bp.slot,
    bp.slot_start_date_time,
    bp.epoch,
    bp.epoch_start_date_time,
    ifNull(va.organisation, 'unknown') AS organisation,
    ifNull(va.allocator, 'unknown') AS allocator,
    ifNull(va.operator_organisation, 'unknown') AS operator_organisation,
    ifNull(va.operator, 'unknown') AS operator,
    bp.proposer_validator_index,
    bp.block_root,
    bp.`status`
FROM {{ index .dep "{{transformation}}" "fct_block_proposer" "helpers" "from" }} AS bp FINAL
GLOBAL ASOF LEFT JOIN (
    SELECT validator_index, from_epoch, nullIf(organisation, '') AS organisation, nullIf(allocator, '') AS allocator,
        nullIf(operator_organisation, '') AS operator_organisation, nullIf(operator, '') AS operator
    FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
    -- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
    {{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}WHERE throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty') = 0
        AND {{ else }}WHERE {{ end }}validator_index GLOBAL IN (SELECT proposer_validator_index FROM {{ index .dep "{{transformation}}" "fct_block_proposer" "helpers" "from" }} FINAL WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }}))
) AS va
    ON bp.proposer_validator_index = va.validator_index
    AND bp.epoch >= va.from_epoch
WHERE bp.slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
SETTINGS join_use_nulls = 1
