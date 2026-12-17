---
table: fct_block_proposer_entity
type: incremental
interval:
  type: slot
  max: 50000
schedules:
  forwardfill: "@every 5s"
  backfill: "@every 1m"
tags:
  - slot
  - mev
  - bid
dependencies:
  - "{{transformation}}.fct_block_proposer_head"
  - "{{transformation}}.dim_validator_attribution"
---
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) as updated_date_time,
    bph.slot,
    bph.slot_start_date_time,
    bph.epoch,
    bph.epoch_start_date_time,
    -- A slot with neither a duty nor a gossip proposer index carries proposer index 0 with no pubkey: unknown, not validator 0.
    if(bph.proposer_validator_index = 0 AND bph.proposer_pubkey = '', NULL, va.organisation) AS organisation,
    if(bph.proposer_validator_index = 0 AND bph.proposer_pubkey = '', NULL, va.allocator) AS allocator,
    if(bph.proposer_validator_index = 0 AND bph.proposer_pubkey = '', NULL, va.operator_organisation) AS operator_organisation,
    if(bph.proposer_validator_index = 0 AND bph.proposer_pubkey = '', NULL, va.operator) AS operator
FROM {{ index .dep "{{transformation}}" "fct_block_proposer_head" "helpers" "from" }} AS bph FINAL
GLOBAL ASOF LEFT JOIN (
    SELECT validator_index, from_epoch, nullIf(organisation, '') AS organisation, nullIf(allocator, '') AS allocator,
        nullIf(operator_organisation, '') AS operator_organisation, nullIf(operator, '') AS operator
    FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
    -- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
    {{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}WHERE throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty') = 0
        AND {{ else }}WHERE {{ end }}validator_index GLOBAL IN (SELECT proposer_validator_index FROM {{ index .dep "{{transformation}}" "fct_block_proposer_head" "helpers" "from" }} FINAL WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }}))
) AS va
    ON bph.proposer_validator_index = va.validator_index
    AND bph.epoch >= va.from_epoch
WHERE bph.slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
SETTINGS join_use_nulls = 1;
