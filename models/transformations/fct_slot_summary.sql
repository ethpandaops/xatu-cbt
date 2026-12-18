---
table: fct_slot_summary
type: incremental
interval:
  type: slot
  max: 50000
schedules:
  forwardfill: "@every 30s"
  backfill: "@every 1m"
tags:
  - slot
  - block
  - canonical
dependencies:
  - "{{transformation}}.fct_block_proposer"
  - "{{transformation}}.fct_block"
  - "{{transformation}}.int_block_blob_count_canonical"
  - "{{transformation}}.fct_block_graffiti"
  - "{{transformation}}.dim_validator_attribution"
---
{{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}
-- On the Stakalytics network, fail until dim_validator_attribution has run, so a fresh deployment retries instead of storing unknown.
SELECT throwIf((SELECT count() FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }}) = 0, 'dim_validator_attribution is empty');
{{ end }}
-- One row per slot: whether it was proposed, missed or orphaned, who proposed it, and the block's size and clients,
-- so a slot list can filter and page on the server instead of joining per-slot tables in the browser.
-- MEV relays, builder and value stay in int_block_mev_canonical, which starts at the merge.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
    proposers AS (
        SELECT slot, slot_start_date_time, epoch, epoch_start_date_time, proposer_validator_index, proposer_pubkey, block_root, status
        FROM {{ index .dep "{{transformation}}" "fct_block_proposer" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    blocks AS (
        SELECT
            slot_start_date_time,
            toString(block_root) AS block_root,
            execution_payload_block_number,
            execution_payload_gas_used,
            execution_payload_gas_limit,
            execution_payload_transactions_count
        FROM {{ index .dep "{{transformation}}" "fct_block" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    blobs AS (
        SELECT slot_start_date_time, toString(block_root) AS block_root, blob_count
        FROM {{ index .dep "{{transformation}}" "int_block_blob_count_canonical" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    graffiti AS (
        SELECT slot_start_date_time, block_root, consensus_client, execution_client
        FROM {{ index .dep "{{transformation}}" "fct_block_graffiti" "helpers" "from" }} FINAL
        WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
    ),
    attribution AS (
        SELECT validator_index, from_epoch, nullIf(organisation, '') AS organisation, nullIf(allocator, '') AS allocator,
            nullIf(operator_organisation, '') AS operator_organisation, nullIf(operator, '') AS operator
        FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
        WHERE validator_index GLOBAL IN (SELECT proposer_validator_index FROM proposers)
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    p.slot AS slot,
    p.slot_start_date_time AS slot_start_date_time,
    p.epoch AS epoch,
    p.epoch_start_date_time AS epoch_start_date_time,
    p.status AS status,
    p.block_root AS block_root,
    p.proposer_validator_index AS proposer_validator_index,
    -- A slot with neither a duty nor a gossip proposer index carries proposer index 0 with no pubkey: unknown, not validator 0.
    if(p.proposer_validator_index = 0 AND p.proposer_pubkey = '', NULL, va.organisation) AS organisation,
    if(p.proposer_validator_index = 0 AND p.proposer_pubkey = '', NULL, va.allocator) AS allocator,
    if(p.proposer_validator_index = 0 AND p.proposer_pubkey = '', NULL, va.operator_organisation) AS operator_organisation,
    if(p.proposer_validator_index = 0 AND p.proposer_pubkey = '', NULL, va.operator) AS operator,
    -- Missed slots have no block
    if(p.block_root IS NULL, NULL, nullIf(b.execution_payload_block_number, 0)) AS block_number,
    if(p.block_root IS NULL, NULL, b.execution_payload_gas_used) AS gas_used,
    if(p.block_root IS NULL, NULL, b.execution_payload_gas_limit) AS gas_limit,
    if(p.block_root IS NULL, NULL, b.execution_payload_transactions_count) AS transaction_count,
    -- Blob counts are known for canonical blocks only. A canonical block without a blob count row carries no blobs.
    if(p.status = 'canonical', toUInt32(ifNull(bl.blob_count, 0)), NULL) AS blob_count,
    if(p.block_root IS NULL, NULL, g.consensus_client) AS consensus_client,
    if(p.block_root IS NULL, NULL, g.execution_client) AS execution_client
FROM proposers AS p
GLOBAL LEFT JOIN blocks AS b ON p.slot_start_date_time = b.slot_start_date_time AND p.block_root = b.block_root
GLOBAL LEFT JOIN blobs AS bl ON p.slot_start_date_time = bl.slot_start_date_time AND p.block_root = bl.block_root
GLOBAL LEFT JOIN graffiti AS g ON p.slot_start_date_time = g.slot_start_date_time AND p.block_root = g.block_root
-- The attribution is the proposer's as of the slot's epoch.
GLOBAL ASOF LEFT JOIN attribution AS va ON p.proposer_validator_index = va.validator_index AND p.epoch >= va.from_epoch
SETTINGS join_use_nulls = 1;
