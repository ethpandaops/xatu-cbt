CREATE TABLE int_eigenlayer_pod_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `pod_address` String COMMENT 'The EigenPod contract address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `pod_owner` String COMMENT 'The address that owns the EigenPod, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (`pod_address`)
COMMENT 'EigenLayer EigenPods deployed by the mainnet EigenPodManager, one row per pod with its owner';

CREATE TABLE int_eigenlayer_pod ON CLUSTER '{cluster}' AS int_eigenlayer_pod_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_eigenlayer_pod_local,
    cityHash64(`pod_address`)
);

CREATE TABLE int_eigenlayer_pod_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'The pod event in snake_case: eigen_pod_staked, restaking_activated, validator_restaked, validator_balance_updated, full_withdrawal_redeemed, partial_withdrawal_redeemed, restaked_beacon_chain_eth_withdrawn, non_beacon_chain_eth_received, checkpoint_created, checkpoint_finalized, validator_checkpointed, validator_withdrawn, switch_to_compounding_requested, consolidation_requested, exit_requested or withdrawal_requested',
    `pod_address` String COMMENT 'The EigenPod that emitted the event, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `validator_index` Nullable(UInt32) COMMENT 'The beacon validator index, for validator events from pods up to v1.5.0, which name validators by index' CODEC(ZSTD(1)),
    `pubkey` String COMMENT 'The validator public key for eigen_pod_staked events up to v1.5.0, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `pubkey_hash` String COMMENT 'sha256(pubkey ++ bytes16(0)) of the validator, as pods name validators from v1.6.0 on, also computed for eigen_pod_staked events that carry the full key, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `target_pubkey_hash` String COMMENT 'The pubkey hash of the target validator for consolidation_requested events, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `proof_date_time` Nullable(DateTime) COMMENT 'Beacon chain timestamp the event proves against: the checkpoint timestamp, the balance timestamp, or the withdrawal timestamp. Null when the event has none, or when a balance proof comes from a pod that has never checkpointed' CODEC(ZSTD(1)),
    `amount_gwei` Nullable(UInt64) COMMENT 'The proven validator balance for validator_balance_updated (capped at 32 ETH before checkpoints, and emitted by checkpoints only when it changed), the withdrawn amount for full_withdrawal_redeemed and partial_withdrawal_redeemed, or the requested amount for withdrawal_requested, in gwei' CODEC(ZSTD(1)),
    `amount_wei` Nullable(Int256) COMMENT 'The ETH amount for restaked_beacon_chain_eth_withdrawn and non_beacon_chain_eth_received, or the total share change for checkpoint_finalized, in wei' CODEC(ZSTD(1)),
    `recipient` String COMMENT 'The ETH recipient for withdrawal events, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `validator_count` Nullable(UInt32) COMMENT 'The number of active validators a checkpoint_created event will prove' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (`pod_address`, `event_block_number`, `log_index`)
COMMENT 'Events emitted by EigenLayer EigenPods: validator restaking proofs, balance updates, checkpoints, withdrawals and execution-layer requests';

CREATE TABLE int_eigenlayer_pod_event ON CLUSTER '{cluster}' AS int_eigenlayer_pod_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_eigenlayer_pod_event_local,
    cityHash64(`pod_address`)
);

CREATE TABLE int_eigenlayer_staker_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'The event in snake_case: deposit, pod_shares_updated, new_total_shares, staker_delegated, staker_undelegated, staker_force_undelegated, operator_shares_increased or operator_shares_decreased',
    `staker` String COMMENT 'The staker (the pod owner for pod share events), lowercase 0x-prefixed. Empty for operator_shares_decreased events caused by slashing' CODEC(ZSTD(1)),
    `operator` String COMMENT 'The operator for delegation and operator share events, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `strategy` String COMMENT 'The strategy for deposit and share events, lowercase 0x-prefixed. Pod share events use the EigenLayer native ETH placeholder 0xbeac0eeeeeeeeeeeeeeeeeeeeeeeeeeeeeebeac0' CODEC(ZSTD(1)),
    `token` String COMMENT 'The deposited token for deposit events before the slashing upgrade, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `shares` Int256 COMMENT 'Shares deposited or added or removed for the operator, the signed share change for pod_shares_updated, or the new total of the pod owner for new_total_shares. 0 for delegation events. Pod share removals emit only new_total_shares or nothing, so pod_shares_updated does not sum to a balance' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (`staker`, `event_block_number`, `log_index`)
COMMENT 'EigenLayer staker events: deposits into strategies, EigenPod share changes, delegation to and undelegation from operators, and operator share changes';

CREATE TABLE int_eigenlayer_staker_event ON CLUSTER '{cluster}' AS int_eigenlayer_staker_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_eigenlayer_staker_event_local,
    cityHash64(`staker`)
);

CREATE TABLE int_eigenlayer_withdrawal_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'withdrawal_queued, slashing_withdrawal_queued, withdrawal_completed, slashing_withdrawal_completed or withdrawal_migrated',
    `contract_name` LowCardinality(String) COMMENT 'The contract that emitted the event: strategy_manager (before M2) or delegation_manager',
    `withdrawal_root` String COMMENT 'The withdrawal root, lowercase 0x-prefixed. For withdrawal_migrated, the new root' CODEC(ZSTD(1)),
    `old_withdrawal_root` String COMMENT 'The StrategyManager root a withdrawal_migrated event replaces, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `staker` String COMMENT 'The staker whose shares are withdrawn, lowercase 0x-prefixed. Empty for completion and migration events from the DelegationManager' CODEC(ZSTD(1)),
    `delegated_to` String COMMENT 'The operator the staker was delegated to when queueing, lowercase 0x-prefixed, empty when not delegated or not in the event' CODEC(ZSTD(1)),
    `withdrawer` String COMMENT 'The address allowed to complete the withdrawal, lowercase 0x-prefixed, empty when not in the event' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'The withdrawal nonce of the staker, 0 when not in the event' CODEC(ZSTD(1)),
    `start_block` Nullable(UInt32) COMMENT 'The block the withdrawal delay counts from, for DelegationManager queued withdrawals' CODEC(ZSTD(1)),
    `strategies` Array(String) COMMENT 'Strategies being withdrawn, for queued withdrawals' CODEC(ZSTD(1)),
    `shares` Array(UInt256) COMMENT 'Shares per strategy for queued withdrawals. For slashing_withdrawal_queued these are scaled shares: the payout is the scaled shares times the slashing factor at completion' CODEC(ZSTD(1)),
    `shares_to_withdraw` Array(UInt256) COMMENT 'Shares per strategy the staker withdraws at queue time, for slashing_withdrawal_queued only' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (`withdrawal_root`, `event_block_number`, `log_index`)
COMMENT 'EigenLayer withdrawals queued, completed and migrated, from the StrategyManager before M2 and the DelegationManager from M2 on';

CREATE TABLE int_eigenlayer_withdrawal ON CLUSTER '{cluster}' AS int_eigenlayer_withdrawal_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_eigenlayer_withdrawal_local,
    cityHash64(`withdrawal_root`)
);

CREATE TABLE int_eigenlayer_operator_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'operator_registered, operator_details_modified, delegation_approver_updated, operator_metadata_uri_updated, operator_avs_registered, operator_avs_deregistered, avs_metadata_uri_updated, operator_set_created, operator_added_to_operator_set or operator_removed_from_operator_set',
    `contract_name` LowCardinality(String) COMMENT 'The contract that emitted the event: delegation_manager, avs_directory or allocation_manager',
    `operator` String COMMENT 'The operator, lowercase 0x-prefixed, empty for AVS and operator set events' CODEC(ZSTD(1)),
    `avs` String COMMENT 'The AVS for AVS registration, AVS metadata and operator set events, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `operator_set_id` Nullable(UInt32) COMMENT 'The operator set id within the AVS, for operator set events' CODEC(ZSTD(1)),
    `delegation_approver` String COMMENT 'The delegation approver of the operator, for registration and approver events, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `metadata_uri` String COMMENT 'The metadata URI for metadata events, otherwise empty' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (`operator`, `event_block_number`, `log_index`)
COMMENT 'EigenLayer operator registration, metadata, AVS registration and operator set membership events';

CREATE TABLE int_eigenlayer_operator_event ON CLUSTER '{cluster}' AS int_eigenlayer_operator_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_eigenlayer_operator_event_local,
    cityHash64(`operator`)
);

CREATE TABLE int_eigenlayer_allocation_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'allocation_updated, encumbered_magnitude_updated, max_magnitude_updated, allocation_delay_set, strategy_added_to_operator_set or strategy_removed_from_operator_set',
    `operator` String COMMENT 'The operator, lowercase 0x-prefixed, empty for operator set strategy events' CODEC(ZSTD(1)),
    `avs` String COMMENT 'The AVS of the operator set, lowercase 0x-prefixed, empty when the event has no operator set' CODEC(ZSTD(1)),
    `operator_set_id` Nullable(UInt32) COMMENT 'The operator set id within the AVS' CODEC(ZSTD(1)),
    `strategy` String COMMENT 'The strategy, lowercase 0x-prefixed, empty for allocation_delay_set' CODEC(ZSTD(1)),
    `magnitude` Nullable(UInt64) COMMENT 'The new allocated, encumbered or maximum magnitude, where 1e18 is the whole stake of the operator in the strategy' CODEC(ZSTD(1)),
    `effect_block` Nullable(UInt32) COMMENT 'The block from which an allocation or allocation delay takes effect' CODEC(ZSTD(1)),
    `allocation_delay_blocks` Nullable(UInt32) COMMENT 'The new allocation delay of the operator in blocks, for allocation_delay_set' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (`operator`, `event_block_number`, `log_index`)
COMMENT 'EigenLayer AllocationManager events: operator allocations to operator sets, magnitude changes, allocation delays and operator set strategies';

CREATE TABLE int_eigenlayer_allocation_event ON CLUSTER '{cluster}' AS int_eigenlayer_allocation_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_eigenlayer_allocation_event_local,
    cityHash64(`operator`)
);

CREATE TABLE int_eigenlayer_slashing_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'operator_slashed, operator_shares_slashed, beacon_chain_slashing_factor_decreased, burn_or_redistributable_shares_increased, burn_or_redistributable_shares_decreased, burnable_shares_decreased or burnable_eth_shares_increased. beacon_chain_slashing_factor_decreased follows any net balance decrease a pod checkpoint proves, not only beacon chain slashings',
    `operator` String COMMENT 'The slashed operator, lowercase 0x-prefixed, empty when the event has none' CODEC(ZSTD(1)),
    `staker` String COMMENT 'The pod owner for beacon_chain_slashing_factor_decreased, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1)),
    `avs` String COMMENT 'The AVS of the slashing operator set, lowercase 0x-prefixed, empty when the event has none' CODEC(ZSTD(1)),
    `operator_set_id` Nullable(UInt32) COMMENT 'The slashing operator set id within the AVS' CODEC(ZSTD(1)),
    `slash_id` Nullable(UInt64) COMMENT 'The slash id within the operator set, for burn or redistribution events' CODEC(ZSTD(1)),
    `strategy` String COMMENT 'The slashed strategy, lowercase 0x-prefixed. The native ETH placeholder 0xbeac0eeeeeeeeeeeeeeeeeeeeeeeeeeeeeebeac0 for burnable_eth_shares_increased. Empty for beacon_chain_slashing_factor_decreased and for an operator_slashed event that lists no strategies' CODEC(ZSTD(1)),
    `wad_slashed` Nullable(UInt256) COMMENT 'The fraction of the whole stake of the operator in the strategy that was slashed, where 1e18 is all of it, for operator_slashed' CODEC(ZSTD(1)),
    `shares` Nullable(UInt256) COMMENT 'Shares slashed from the operator and its queued withdrawals for operator_shares_slashed, or shares marked for or cleared from burning or redistribution' CODEC(ZSTD(1)),
    `slashing_factor_before` Nullable(UInt64) COMMENT 'The beacon chain slashing factor of the pod owner before the decrease, where 1e18 is unslashed' CODEC(ZSTD(1)),
    `slashing_factor_after` Nullable(UInt64) COMMENT 'The beacon chain slashing factor of the pod owner after the decrease, where 1e18 is unslashed' CODEC(ZSTD(1)),
    `description` String COMMENT 'The description the AVS gave for the slashing, for operator_slashed' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (`event_block_number`, `log_index`, `strategy`)
COMMENT 'EigenLayer slashing events: operators slashed by AVS operator sets (one row per strategy), slashed operator shares, beacon chain slashing factor decreases and burn or redistribution of slashed shares';

CREATE TABLE int_eigenlayer_slashing_event ON CLUSTER '{cluster}' AS int_eigenlayer_slashing_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_eigenlayer_slashing_event_local,
    cityHash64(`event_block_number`, `log_index`)
);

CREATE TABLE fct_eigenlayer_validator_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `validator_index` UInt32 COMMENT 'The beacon chain validator index' CODEC(ZSTD(1)),
    `pubkey` String COMMENT 'The validator public key, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `pubkey_hash` String COMMENT 'sha256(pubkey ++ bytes16(0)), the name EigenPods use for the validator from v1.6.0 on, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `withdrawal_credentials` String COMMENT 'The latest 0x01 or 0x02 withdrawal credentials of the validator' CODEC(ZSTD(1)),
    `pod_address` String COMMENT 'The EigenPod the withdrawal credentials point at, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `pod_owner` String COMMENT 'The address that owns the EigenPod, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `pod_created_date_time` DateTime COMMENT 'Timestamp of the block that deployed the EigenPod' CODEC(ZSTD(1)),
    `operator` String COMMENT 'The operator the pod owner is currently delegated to, lowercase 0x-prefixed, empty when not delegated' CODEC(ZSTD(1)),
    `restaked_date_time` Nullable(DateTime) COMMENT 'Timestamp of the block in which the pod last proved the withdrawal credentials of the validator, null when it never did' CODEC(ZSTD(1)),
    `withdrawn_date_time` Nullable(DateTime) COMMENT 'Timestamp of the block in which the pod last proved the validator fully withdrawn, null when it never did' CODEC(ZSTD(1)),
    `is_restaked` Bool COMMENT 'Whether the pod has proved the validator and not proved it fully withdrawn since',
    `last_balance_gwei` Nullable(UInt64) COMMENT 'The validator balance in gwei from the latest balance update the pod emitted, null when none. Capped at 32 ETH before checkpoints, and checkpoints emit an update only when the balance changed' CODEC(ZSTD(1)),
    `last_balance_proof_date_time` Nullable(DateTime) COMMENT 'The beacon chain timestamp that balance update proves against, null when none or when the pod had never checkpointed' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(pod_created_date_time)
ORDER BY (`validator_index`)
COMMENT 'Beacon chain validators whose withdrawal credentials point at an EigenLayer EigenPod, with the pod owner, its delegated operator and the restaking state of the validator';

CREATE TABLE fct_eigenlayer_validator ON CLUSTER '{cluster}' AS fct_eigenlayer_validator_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_eigenlayer_validator_local,
    cityHash64(`validator_index`)
);

CREATE TABLE fct_eigenlayer_withdrawal_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `withdrawal_root` String COMMENT 'The withdrawal root, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `contract_name` LowCardinality(String) COMMENT 'The contract that queued the withdrawal: strategy_manager (before M2) or delegation_manager',
    `staker` String COMMENT 'The staker whose shares are withdrawn, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `delegated_to` String COMMENT 'The operator the staker was delegated to when queueing, lowercase 0x-prefixed, empty when not delegated' CODEC(ZSTD(1)),
    `withdrawer` String COMMENT 'The address allowed to complete the withdrawal, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `nonce` UInt64 COMMENT 'The withdrawal nonce of the staker' CODEC(ZSTD(1)),
    `start_block` Nullable(UInt32) COMMENT 'The block the withdrawal delay counts from, for DelegationManager withdrawals' CODEC(ZSTD(1)),
    `strategies` Array(String) COMMENT 'Strategies being withdrawn' CODEC(ZSTD(1)),
    `shares` Array(UInt256) COMMENT 'Shares per strategy. For withdrawals queued after the slashing upgrade these are scaled shares: the payout is the scaled shares times the slashing factor at completion' CODEC(ZSTD(1)),
    `shares_to_withdraw` Array(UInt256) COMMENT 'Shares per strategy the staker withdraws at queue time, for withdrawals queued after the slashing upgrade only' CODEC(ZSTD(1)),
    `queued_block_number` UInt64 COMMENT 'Execution block number the withdrawal was queued in' CODEC(ZSTD(1)),
    `queued_date_time` DateTime COMMENT 'Timestamp of the block the withdrawal was queued in' CODEC(ZSTD(1)),
    `queued_transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that queued the withdrawal' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'queued, completed, or migrated (a StrategyManager withdrawal moved to the DelegationManager, where migrated_to_withdrawal_root has its own row)',
    `completed_block_number` Nullable(UInt64) COMMENT 'Execution block number the withdrawal was completed in, null while queued' CODEC(ZSTD(1)),
    `completed_date_time` Nullable(DateTime) COMMENT 'Timestamp of the block the withdrawal was completed in, null while queued' CODEC(ZSTD(1)),
    `completed_transaction_hash` Nullable(FixedString(66)) COMMENT 'Execution transaction hash that completed the withdrawal, null while queued' CODEC(ZSTD(1)),
    `migrated_to_withdrawal_root` String COMMENT 'The DelegationManager root a migrated withdrawal moved to, lowercase 0x-prefixed, otherwise empty' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(queued_date_time)
ORDER BY (`withdrawal_root`)
COMMENT 'EigenLayer queued withdrawals, one row per withdrawal root, with whether and when each was completed or migrated';

CREATE TABLE fct_eigenlayer_withdrawal ON CLUSTER '{cluster}' AS fct_eigenlayer_withdrawal_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_eigenlayer_withdrawal_local,
    cityHash64(`withdrawal_root`)
);

CREATE TABLE dim_eigenlayer_operator_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `operator` String COMMENT 'The operator address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `registered_block_number` UInt64 COMMENT 'Execution block number the operator first registered in' CODEC(ZSTD(1)),
    `registered_date_time` DateTime COMMENT 'Timestamp of the block the operator first registered in' CODEC(ZSTD(1)),
    `delegation_approver` String COMMENT 'The current delegation approver of the operator, lowercase 0x-prefixed, 0x0000000000000000000000000000000000000000 when anyone may delegate' CODEC(ZSTD(1)),
    `metadata_uri` String COMMENT 'The latest metadata URI of the operator, empty when never set' CODEC(ZSTD(1)),
    `avs_count` UInt32 COMMENT 'AVSs the operator is currently registered with in the AVSDirectory' CODEC(ZSTD(1)),
    `operator_set_count` UInt32 COMMENT 'Operator sets the operator is currently a member of in the AllocationManager' CODEC(ZSTD(1)),
    `delegated_staker_count` UInt32 COMMENT 'Stakers currently delegated to the operator, not counting the operator itself' CODEC(ZSTD(1)),
    `restaked_validator_count` UInt32 COMMENT 'Restaked beacon chain validators whose pod owner is currently delegated to the operator' CODEC(ZSTD(1)),
    `slashing_count` UInt32 COMMENT 'OperatorSlashed events for the operator' CODEC(ZSTD(1)),
    `last_slashed_date_time` Nullable(DateTime) COMMENT 'Timestamp of the block of the latest slashing of the operator, null when never slashed' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(registered_date_time)
ORDER BY (`operator`)
COMMENT 'EigenLayer operators with their registration, current metadata, AVS and operator set registrations, delegated stakers, restaked validators and slashings';

CREATE TABLE dim_eigenlayer_operator ON CLUSTER '{cluster}' AS dim_eigenlayer_operator_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_eigenlayer_operator_local,
    cityHash64(`operator`)
);
