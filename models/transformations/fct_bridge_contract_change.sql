---
table: fct_bridge_contract_change
type: scheduled
schedule: "@every 1h"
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
-- Rebuilds the whole timeline from the bridge change models every hour. They start at different blocks,
-- so an incremental model would wait for the latest start of them all and miss the history before it.
-- LayerZero rows are kept for registry apps and defaults only, so the timeline stays at a few thousand rows and
-- a full rebuild is cheap. The DELETE below drops rows a source no longer has. It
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
    described_calls AS (
        SELECT transaction_hash, contract AS address
        FROM {{ index .dep "{{transformation}}" "int_arbitrum_config_event" "helpers" "from" }} FINAL
        WHERE event_name != 'owner_function_called'
        UNION DISTINCT
        SELECT transaction_hash, address
        FROM {{ index .dep "{{transformation}}" "int_bridge_contract_change" "helpers" "from" }} FINAL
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
                event_name IN ('role_granted', 'role_revoked', 'role_admin_changed', 'prover_set'), 'permission',
                event_name IN ('verifier_set', 'verification_key_set'), 'verifier',
                event_name IN ('disabled_proof_systems_set', 'optimistic_mode_set', 'enforced_batch_mode_set',
                    'finalization_period_seconds_set', 'withdrawal_limit_set', 'state_root_set'), 'safeguard',
                event_name IN ('portal_migrated', 'eth_migrated', 'liquidity_migrated', 'liquidity_received',
                    'portal_authorized', 'lockbox_authorized'), 'custody',
                event_name = 'initialized', 'initialize',
                event_name IN ('paused', 'pause_extended'), 'pause',
                event_name = 'unpaused', 'unpause',
                event_name IN ('changed_master_copy', 'address_set', 'implementation_set', 'diamond_cut'), 'upgrade',
                event_name IN ('respected_game_type_set', 'retirement_timestamp_set', 'dispute_game_blacklisted'), 'game_type',
                'config'
            ) AS change_type,
            multiIf(
                event_name IN ('role_granted', 'role_revoked', 'role_admin_changed', 'address_set'), topic1,
                event_name = 'prover_set', new_address,
                event_name = 'implementation_set', toString(reinterpretAsUInt256(reverse(unhex(substring(topic2, 3))))),
                event_name IN ('implementation_args_set', 'init_bond_updated'),
                    toString(reinterpretAsUInt256(reverse(unhex(substring(topic1, 3))))),
                event_name = 'config_update',
                    toString(reinterpretAsUInt256(reverse(unhex(if(topic2 != '', substring(topic2, 3), substring(topic1, 3)))))),
                ''
            ) AS subject,
            multiIf(
                previous_address != '', previous_address,
                event_name = 'disabled_proof_systems_set', toString(reinterpretAsUInt256(reverse(unhex(substring(topic1, 3))))),
                event_name = 'finalization_period_seconds_set',
                    toString(reinterpretAsUInt256(reverse(unhex(substring(data, 3, 64))))),
                event_name = 'verification_key_set', topic1,
                ''
            ) AS previous_value,
            multiIf(
                -- BatchSubmitterSet(address) only ever adds, and has no flag.
                event_name = 'prover_set', if(substring(data, 66, 1) = '0', 'false', 'true'),
                new_address != '', new_address,
                event_name = 'disabled_proof_systems_set', toString(reinterpretAsUInt256(reverse(unhex(substring(topic2, 3))))),
                -- EnableOptimisticMode() and DisableOptimisticMode() have no arguments.
                topic0 = '0x26cf5e39429c85f7657b1e1f24aa2eb5a5882942a3f4a0dcd42844579bf7850a', 'true',
                topic0 = '0x334fa04f09bf04163481cd42794a867682f0b5ccb521db4fc4dbcca8a1e755ac', 'false',
                event_name = 'optimistic_mode_set', if(endsWith(topic1, '1'), 'true', 'false'),
                event_name = 'enforced_batch_mode_set', if(substring(data, 66, 1) = '1', 'true', 'false'),
                event_name = 'finalization_period_seconds_set',
                    toString(reinterpretAsUInt256(reverse(unhex(substring(data, 67, 64))))),
                event_name = 'withdrawal_limit_set', toString(reinterpretAsUInt256(reverse(unhex(substring(data, 3, 64))))),
                event_name = 'verification_key_set' AND topic2 != '', topic2,
                event_name IN ('verification_key_set', 'state_root_set'), substring(data, 1, 66),
                event_name = 'respected_game_type_set',
                    toString(reinterpretAsUInt256(reverse(unhex(if(topic1 != '', substring(topic1, 3), substring(data, 3, 64)))))),
                event_name = 'config_update',
                    concat('0x', substring(data, 131, 2 * toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 67, 64))))))),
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
                event_name IN ('inbox_toggle', 'outbox_toggle', 'rollup_updated', 'sequencer_inbox_updated', 'outbox_set',
                    'old_outbox_removed', 'inbox_set', 'sequencer_inbox_set', 'delayed_inbox_set'), 'custody',
                event_name = 'upgrade_executed', 'upgrade',
                event_name IN ('target_call_executed', 'owner_function_called', 'assertion_force_created',
                    'assertion_force_confirmed', 'stakers_force_refunded'), 'admin',
                event_name IN ('wasm_module_root_set', 'challenge_manager_set'), 'verifier',
                'config'
            ) AS change_type,
            if(
                event_name NOT IN ('upgrade_executed', 'target_call_executed')
                    AND (related_address IS NOT NULL OR enabled IS NOT NULL OR value_bytes32 IS NOT NULL OR value IS NOT NULL),
                ifNull(subject_address, ''),
                ''
            ) AS subject,
            '' AS previous_value,
            multiIf(
                event_name IN ('upgrade_executed', 'target_call_executed'), ifNull(subject_address, ''),
                related_address IS NOT NULL, assumeNotNull(related_address),
                enabled IS NOT NULL, toString(assumeNotNull(enabled)),
                value_bytes32 IS NOT NULL, toString(assumeNotNull(value_bytes32)),
                value IS NOT NULL, toString(assumeNotNull(value)),
                ifNull(subject_address, '')
            ) AS new_value
        FROM {{ index .dep "{{transformation}}" "int_arbitrum_config_event" "helpers" "from" }} FINAL
        WHERE event_name NOT IN ('upgraded_secondary', 'user_stake_updated')
            AND NOT (
                event_name = 'owner_function_called'
                AND (transaction_hash, contract) GLOBAL IN (SELECT transaction_hash, address FROM described_calls)
            )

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
                event_name IN ('uln_config_set', 'default_uln_config_set'), 'dvn_config',
                event_name = 'delegate_set', 'permission',
                'config'
            ) AS change_type,
            concat(ifNull(oapp, ''), if(eid IS NULL, '', concat('@', toString(assumeNotNull(eid))))) AS subject,
            '' AS previous_value,
            multiIf(
                event_name IN ('uln_config_set', 'default_uln_config_set'),
                    concat(
                        'confirmations=', multiIf(
                            event_name = 'uln_config_set' AND confirmations = 0, 'default',
                            confirmations = 18446744073709551615, 'none',
                            toString(ifNull(confirmations, 0))
                        ),
                        ' required=', multiIf(
                            event_name = 'uln_config_set' AND required_dvn_count = 0, 'default',
                            required_dvn_count = 255, 'none',
                            arrayStringConcat(required_dvns, ',')
                        ),
                        ' optional=', multiIf(
                            event_name = 'uln_config_set' AND optional_dvn_count = 0, 'default',
                            optional_dvn_count = 255, 'none',
                            arrayStringConcat(optional_dvns, ',')
                        ),
                        ' threshold=', toString(ifNull(optional_dvn_threshold, 0))
                    ),
                event_name IN ('receive_library_timeout_set', 'default_receive_library_timeout_set'),
                    concat(ifNull(library, ''), ' until ', toString(ifNull(expiry, 0))),
                event_name IN ('executor_config_set', 'default_executor_config_set'),
                    concat(ifNull(executor, ''), ' max_message_size=', toString(ifNull(max_message_size, 0))),
                delegate IS NOT NULL, assumeNotNull(delegate),
                peer IS NOT NULL, assumeNotNull(peer),
                ifNull(library, '')
            ) AS new_value
        FROM {{ index .dep "{{transformation}}" "int_layerzero_config_change" "helpers" "from" }} FINAL
        WHERE oapp IS NULL OR oapp GLOBAL IN (SELECT address FROM registry)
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
