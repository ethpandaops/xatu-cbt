---
table: fct_attestation_liveness_by_entity_head
type: incremental
interval:
  type: slot
  max: 50000
schedules:
  forwardfill: "@every 5s"
  backfill: "@every 30s"
tags:
  - slot
  - attestation
  - head
  - entity
dependencies:
  - "{{transformation}}.fct_attestation_correctness_by_validator_head"
  - "{{transformation}}.dim_validator_attribution"
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH attestations_with_attribution AS (
    SELECT
        acv.slot,
        acv.slot_start_date_time,
        acv.epoch,
        acv.epoch_start_date_time,
        ifNull(va.organisation, 'unknown') AS organisation,
        ifNull(va.operator_organisation, 'unknown') AS operator_organisation,
        acv.block_root
    FROM {{ index .dep "{{transformation}}" "fct_attestation_correctness_by_validator_head" "helpers" "from" }} AS acv FINAL
    GLOBAL ASOF LEFT JOIN (
        SELECT validator_index, from_epoch, nullIf(organisation, '') AS organisation, nullIf(operator_organisation, '') AS operator_organisation
        FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
        -- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
        {{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}WHERE throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty') = 0{{ end }}
    ) AS va
        ON acv.attesting_validator_index = va.validator_index
        AND acv.epoch >= va.from_epoch
    WHERE acv.slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
)

SELECT
    fromUnixTimestamp({{ .task.start }}) as updated_date_time,
    slot,
    slot_start_date_time,
    epoch,
    epoch_start_date_time,
    organisation,
    operator_organisation,
    countIf(block_root IS NOT NULL) as attestation_count,
    countIf(block_root IS NULL) as missed_count
FROM attestations_with_attribution
GROUP BY slot, slot_start_date_time, epoch, epoch_start_date_time, organisation, operator_organisation
SETTINGS join_use_nulls = 1
