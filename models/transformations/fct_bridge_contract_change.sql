---
table: fct_bridge_contract_change
type: scheduled
schedule: "@every 10m"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.dim_bridge_contract"
  - "{{transformation}}.int_bridge_contract_implementation"
  - "{{transformation}}.int_bridge_contract_change"
  - "{{transformation}}.int_arbitrum_config_event"
  - "{{transformation}}.int_lighter_contract_change"
  - "{{transformation}}.int_layerzero_config_change"
---
-- Rebuilds the whole timeline from the bridge change models on every run. They start at different blocks,
-- so an incremental model would wait for the latest start of them all and miss the history before it.
-- The timeline is small, so a full rebuild is cheap, and the DELETE below drops rows a source no longer has. It
-- removes only rows older than this run, so a late delete never removes a later run's rows.
SELECT throwIf(
    (SELECT count() FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL) = 0
        AND '{{ .env.NETWORK }}' = 'mainnet',
    'dim_bridge_contract is empty, waiting for it to run'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    registry AS (
        SELECT address, start_block, chain, protocol, role, label, shared_with
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    ),
    first_registry AS (
        SELECT
            address,
            argMin(chain, start_block) AS chain,
            argMin(protocol, start_block) AS protocol,
            argMin(role, start_block) AS role,
            argMin(label, start_block) AS label,
            argMin(shared_with, start_block) AS shared_with
        FROM registry
        GROUP BY address
    ),
    changes AS (
        SELECT
            'int_bridge_contract_implementation' AS source,
            block_number,
            block_date_time,
            transaction_index,
            transaction_hash,
            toUInt32(0) AS log_index,
            toUInt32(0) AS item_index,
            address,
            '' AS source_chain,
            concat(slot_name, '_slot_set') AS event_name,
            if(slot_name = 'admin', 'admin', 'upgrade') AS change_type,
            '' AS subject,
            previous_address AS previous_value,
            new_address AS new_value
        FROM {{ index .dep "{{transformation}}" "int_bridge_contract_implementation" "helpers" "from" }} FINAL

        UNION ALL

        SELECT
            'int_bridge_contract_change' AS source,
            block_number,
            block_date_time,
            transaction_index,
            transaction_hash,
            log_index,
            toUInt32(0) AS item_index,
            address,
            '' AS source_chain,
            event_name,
            multiIf(
                event_name IN ('ownership_transferred', 'ownership_transfer_started'), 'owner',
                event_name IN ('added_owner', 'removed_owner', 'changed_threshold', 'changed_guard', 'enabled_module',
                    'disabled_module', 'changed_fallback_handler'), 'admin',
                event_name IN ('role_granted', 'role_revoked', 'role_admin_changed'), 'permission',
                event_name IN ('portal_migrated', 'eth_migrated', 'liquidity_migrated', 'liquidity_received',
                    'portal_authorized', 'lockbox_authorized'), 'custody',
                event_name = 'initialized', 'initialize',
                event_name IN ('paused', 'pause_extended'), 'pause',
                event_name = 'unpaused', 'unpause',
                event_name IN ('changed_master_copy', 'address_set', 'implementation_set'), 'upgrade',
                event_name IN ('respected_game_type_set', 'retirement_timestamp_set', 'dispute_game_blacklisted'), 'game_type',
                'config'
            ) AS change_type,
            multiIf(
                event_name IN ('role_granted', 'role_revoked', 'role_admin_changed', 'address_set'), topic1,
                event_name = 'implementation_set', toString(reinterpretAsUInt256(reverse(unhex(substring(topic2, 3))))),
                event_name IN ('implementation_args_set', 'init_bond_updated'),
                    toString(reinterpretAsUInt256(reverse(unhex(substring(topic1, 3))))),
                ''
            ) AS subject,
            previous_address AS previous_value,
            multiIf(
                new_address != '', new_address,
                event_name = 'respected_game_type_set', toString(reinterpretAsUInt256(reverse(unhex(substring(topic1, 3))))),
                event_name = 'init_bond_updated', toString(reinterpretAsUInt256(reverse(unhex(substring(topic2, 3))))),
                event_name IN ('proof_maturity_delay_seconds_set', 'retirement_timestamp_set', 'changed_threshold'),
                    toString(reinterpretAsUInt256(reverse(unhex(substring(data, 3, 64))))),
                ''
            ) AS new_value
        FROM {{ index .dep "{{transformation}}" "int_bridge_contract_change" "helpers" "from" }} FINAL

        UNION ALL

        SELECT
            'int_arbitrum_config_event' AS source,
            block_number,
            block_date_time,
            transaction_index,
            transaction_hash,
            log_index,
            toUInt32(item_index) AS item_index,
            contract AS address,
            chain AS source_chain,
            event_name,
            multiIf(
                event_name IN ('validators_set', 'allow_list_enabled_updated', 'allow_list_address_set',
                    'validator_whitelist_disabled_set', 'batch_poster_set', 'sequencer_set', 'batch_poster_manager_set',
                    'set_valid_keyset', 'invalidate_keyset', 'whitelist_source_updated', 'any_trust_fast_confirmer_set'), 'permission',
                event_name = 'pause_toggled', if(ifNull(enabled, false), 'pause', 'unpause'),
                event_name IN ('upgraded_secondary', 'upgrade_executed'), 'upgrade',
                event_name IN ('target_call_executed', 'owner_function_called'), 'admin',
                event_name IN ('wasm_module_root_set', 'challenge_manager_set'), 'verifier',
                'config'
            ) AS change_type,
            if(
                related_address IS NOT NULL OR enabled IS NOT NULL OR value_bytes32 IS NOT NULL OR value IS NOT NULL,
                ifNull(subject_address, ''),
                ''
            ) AS subject,
            '' AS previous_value,
            multiIf(
                related_address IS NOT NULL, assumeNotNull(related_address),
                enabled IS NOT NULL, toString(assumeNotNull(enabled)),
                value_bytes32 IS NOT NULL, toString(assumeNotNull(value_bytes32)),
                value IS NOT NULL, toString(assumeNotNull(value)),
                ifNull(subject_address, '')
            ) AS new_value
        FROM {{ index .dep "{{transformation}}" "int_arbitrum_config_event" "helpers" "from" }} FINAL

        UNION ALL

        SELECT
            'int_lighter_contract_change' AS source,
            block_number,
            block_date_time,
            transaction_index,
            transaction_hash,
            toUInt32(0) AS log_index,
            toUInt32(0) AS item_index,
            contract AS address,
            chain AS source_chain,
            change AS event_name,
            multiIf(
                change IN ('verifier', 'desert_verifier', 'state_root_verifier'), 'verifier',
                change IN ('additional', 'upgrade_announced', 'upgrade_cancelled'), 'upgrade',
                change IN ('governance', 'governor', 'pause_guardian', 'emergency_guardian'), 'admin',
                change IN ('validator_added', 'validator_removed'), 'permission',
                change IN ('pause_started', 'pause_extended', 'desert_mode'), 'pause',
                change = 'pause_ended', 'unpause',
                'config'
            ) AS change_type,
            '' AS subject,
            previous_value,
            new_value
        FROM {{ index .dep "{{transformation}}" "int_lighter_contract_change" "helpers" "from" }} FINAL

        UNION ALL

        SELECT
            'int_layerzero_config_change' AS source,
            block_number,
            block_date_time,
            transaction_index,
            transaction_hash,
            log_index,
            entry_index AS item_index,
            contract AS address,
            'layerzero' AS source_chain,
            event_name,
            multiIf(
                event_name IN ('uln_config_set', 'default_uln_config_set', 'executor_config_set', 'default_executor_config_set'), 'dvn_config',
                event_name = 'delegate_set', 'permission',
                'config'
            ) AS change_type,
            concat(ifNull(oapp, ''), if(eid IS NULL, '', concat('@', toString(assumeNotNull(eid))))) AS subject,
            '' AS previous_value,
            multiIf(
                event_name IN ('uln_config_set', 'default_uln_config_set'),
                    concat(
                        'confirmations=', toString(ifNull(confirmations, 0)),
                        ' required=', arrayStringConcat(required_dvns, ','),
                        ' optional=', arrayStringConcat(optional_dvns, ','),
                        ' threshold=', toString(ifNull(optional_dvn_threshold, 0))
                    ),
                event_name IN ('executor_config_set', 'default_executor_config_set'),
                    concat(ifNull(executor, ''), ' max_message_size=', toString(ifNull(max_message_size, 0))),
                delegate IS NOT NULL, assumeNotNull(delegate),
                peer IS NOT NULL, assumeNotNull(peer),
                ifNull(library, '')
            ) AS new_value
        FROM {{ index .dep "{{transformation}}" "int_layerzero_config_change" "helpers" "from" }} FINAL
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    c.block_date_time AS block_date_time,
    c.block_number AS block_number,
    c.transaction_index AS transaction_index,
    c.transaction_hash AS transaction_hash,
    c.log_index AS log_index,
    c.item_index AS item_index,
    multiIf(r.chain != '', r.chain, f.chain != '', f.chain, c.source_chain) AS chain,
    multiIf(r.protocol != '', r.protocol, f.protocol != '', f.protocol, c.source = 'int_layerzero_config_change', 'layerzero_v2', '') AS protocol,
    c.address AS address,
    if(r.label != '', r.label, f.label) AS label,
    if(r.address != '', r.shared_with, f.shared_with) AS shared_with,
    if(r.role != '', r.role, f.role) AS role,
    c.change_type AS change_type,
    c.event_name AS event_name,
    c.subject AS subject,
    c.previous_value AS previous_value,
    c.new_value AS new_value,
    c.source AS source
FROM changes AS c
GLOBAL ASOF LEFT JOIN registry AS r ON c.address = r.address AND c.block_number >= r.start_block
GLOBAL LEFT JOIN first_registry AS f ON c.address = f.address
SETTINGS join_use_nulls = 0;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
SETTINGS lightweight_deletes_sync = 0
{{ end }};
