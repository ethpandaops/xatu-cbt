CREATE TABLE int_lighter_asset_config_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain of the asset: lighter' CODEC(ZSTD(1)),
    `asset_index` UInt16 COMMENT 'Lighter asset index: 1 is ETH, 3 is USDC' CODEC(ZSTD(1)),
    `token_address` Nullable(String) COMMENT 'ERC-20 token of the asset, null for ETH' CODEC(ZSTD(1)),
    `tick_size` UInt128 COMMENT 'Smallest units of the token, or wei for ETH, in one tick of the asset' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the RegisterAssetConfig event' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that registered the asset' CODEC(ZSTD(1)),
    `rollup` String COMMENT 'Lighter rollup contract that registered it, lowercase 0x-prefixed' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (chain, asset_index)
COMMENT 'Every asset registered on the Lighter rollup contract, with its token and tick size';

CREATE TABLE int_lighter_asset_config ON CLUSTER '{cluster}' AS int_lighter_asset_config_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lighter_asset_config_local,
    cityHash64(chain, asset_index)
);

CREATE TABLE int_lighter_deposit_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the deposit goes to: lighter' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the Deposit event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that made the deposit' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the Deposit event in the block' CODEC(ZSTD(1)),
    `rollup` String COMMENT 'Lighter rollup contract that emitted the event, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `from_address` Nullable(String) COMMENT 'Account that sent the funds, from the priority request queued with the deposit' CODEC(ZSTD(1)),
    `to_address` String COMMENT 'L1 address of the receiving Lighter account, zero for system accounts' CODEC(ZSTD(1)),
    `account_index` UInt64 COMMENT 'Index of the receiving Lighter account' CODEC(ZSTD(1)),
    `asset_index` UInt16 COMMENT 'Lighter asset index: 1 is ETH, 3 is USDC' CODEC(ZSTD(1)),
    `route_type` Nullable(UInt8) COMMENT 'Where the deposit is credited, 0 for perpetuals, null before the event carried it' CODEC(ZSTD(1)),
    `base_amount` UInt128 COMMENT 'Amount as emitted, in ticks of the asset' CODEC(ZSTD(1)),
    `token_address` Nullable(String) COMMENT 'ERC-20 token deposited, null for ETH' CODEC(ZSTD(1)),
    `amount` Nullable(UInt256) COMMENT 'Amount in the token''s smallest unit, or wei for ETH' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, log_index)
COMMENT 'Every deposit into the Lighter rollup contract on L1';

CREATE TABLE int_lighter_deposit ON CLUSTER '{cluster}' AS int_lighter_deposit_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lighter_deposit_local,
    cityHash64(chain, block_number)
);

CREATE TABLE int_lighter_withdrawal_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the withdrawal comes from: lighter' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the WithdrawPending event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that paid out the withdrawal' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the WithdrawPending event in the block' CODEC(ZSTD(1)),
    `rollup` String COMMENT 'Lighter rollup contract that paid it, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `from_address` String COMMENT 'L1 address of the Lighter account withdrawn from' CODEC(ZSTD(1)),
    `to_address` String COMMENT 'Address paid, which is always the account''s L1 address' CODEC(ZSTD(1)),
    `asset_index` UInt16 COMMENT 'Lighter asset index: 1 is ETH, 3 is USDC' CODEC(ZSTD(1)),
    `base_amount` UInt128 COMMENT 'Amount as emitted, in ticks of the asset' CODEC(ZSTD(1)),
    `token_address` Nullable(String) COMMENT 'ERC-20 token paid, null for ETH' CODEC(ZSTD(1)),
    `amount` Nullable(UInt256) COMMENT 'Amount in the token''s smallest unit, or wei for ETH' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, log_index)
COMMENT 'Every withdrawal the Lighter rollup contract paid out on L1';

CREATE TABLE int_lighter_withdrawal ON CLUSTER '{cluster}' AS int_lighter_withdrawal_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lighter_withdrawal_local,
    cityHash64(chain, block_number)
);

CREATE TABLE int_lighter_priority_request_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the request goes to: lighter' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the NewPriorityRequest event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that queued the request' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the NewPriorityRequest event in the block' CODEC(ZSTD(1)),
    `rollup` String COMMENT 'Lighter rollup contract that queued it, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `sender` String COMMENT 'Account the request is queued for, as emitted: the caller, or the user a messaging contract forwarded' CODEC(ZSTD(1)),
    `serial_id` UInt64 COMMENT 'Position of the request in the priority queue' CODEC(ZSTD(1)),
    `pubdata_type` UInt8 COMMENT 'Request type as emitted, with codes that differ between contract versions' CODEC(ZSTD(1)),
    `pubdata` String COMMENT 'Request data as emitted, 0x-prefixed hex' CODEC(ZSTD(1)),
    `expiration_date_time` DateTime COMMENT 'Time after which an unexecuted request lets anyone put the contract in desert mode' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, log_index)
COMMENT 'Every priority request queued on the Lighter rollup contract';

CREATE TABLE int_lighter_priority_request ON CLUSTER '{cluster}' AS int_lighter_priority_request_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lighter_priority_request_local,
    cityHash64(chain, block_number)
);

CREATE TABLE int_lighter_batch_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain of the batch: lighter' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `rollup` String COMMENT 'Lighter rollup contract that emitted the event, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'commit, verification, execution, revert or state_root_update' CODEC(ZSTD(1)),
    `batch_number` UInt64 COMMENT 'Batch committed, verified or given a new state root, the last batch executed, or for revert the number of batches left committed. A revert frees the later numbers for new batches' CODEC(ZSTD(1)),
    `batch_size` Nullable(UInt32) COMMENT 'Number of Lighter blocks in the batch, for commit and verification' CODEC(ZSTD(1)),
    `end_block_number` Nullable(UInt64) COMMENT 'Last Lighter block in the batch, for commit, verification and execution' CODEC(ZSTD(1)),
    `old_state_root` Nullable(FixedString(66)) COMMENT 'State root replaced, for state_root_update' CODEC(ZSTD(1)),
    `new_state_root` Nullable(FixedString(66)) COMMENT 'State root that replaced it, for state_root_update' CODEC(ZSTD(1)),
    `executed_priority_request_count` Nullable(UInt64) COMMENT 'Priority requests executed after the transaction, for execution, or null when it did not change. Requests with a serial_id at least the latest count are still open' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, log_index)
COMMENT 'Every batch commit, verification, execution, revert and state root replacement on the Lighter rollup contract';

CREATE TABLE int_lighter_batch ON CLUSTER '{cluster}' AS int_lighter_batch_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lighter_batch_local,
    cityHash64(chain, block_number)
);

CREATE TABLE int_lighter_proof_verification_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain of the proof: lighter' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the transaction' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that checked the proof' CODEC(ZSTD(1)),
    `internal_index` UInt32 COMMENT 'Position of the verifier call among the transaction''s traces' CODEC(ZSTD(1)),
    `rollup` String COMMENT 'Lighter rollup contract that called the verifier, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `purpose` LowCardinality(String) COMMENT 'batch, state_root_upgrade, escape_hatch (a desert exit) or other' CODEC(ZSTD(1)),
    `batch_number` Nullable(UInt64) COMMENT 'Batch the proof verified, for batch proofs' CODEC(ZSTD(1)),
    `verifier` String COMMENT 'Contract the rollup called, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `verifier_implementation` String COMMENT 'Code that checked the proof: the implementation behind a verifier proxy, or the verifier itself' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, internal_index)
COMMENT 'Every proof the Lighter rollup contract checked, with the verifier that checked it';

CREATE TABLE int_lighter_proof_verification ON CLUSTER '{cluster}' AS int_lighter_proof_verification_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lighter_proof_verification_local,
    cityHash64(chain, block_number)
);

CREATE TABLE int_lighter_contract_change_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain of the contract: lighter' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the change' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that made the change' CODEC(ZSTD(1)),
    `contract` String COMMENT 'Contract changed, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `contract_role` LowCardinality(String) COMMENT 'Role of the contract in dim_bridge_contract: rollup, verifier, governance or upgrade_gatekeeper' CODEC(ZSTD(1)),
    `change` LowCardinality(String) COMMENT 'implementation, verifier, desert_verifier, governance, additional, state_root_verifier, desert_mode, pause_started, pause_extended, pause_ended, pause_guardian, emergency_guardian, governor, validator_added, validator_removed, upgrade_announced, upgrade_cancelled or notice_period' CODEC(ZSTD(1)),
    `previous_value` String COMMENT 'Address before a storage or guardian change, false for desert_mode, empty otherwise' CODEC(ZSTD(1)),
    `new_value` String COMMENT 'Address after a storage, guardian, governor or validator change, true for desert_mode, the pause tier and expiry, the announced targets with version and notice, the cancelled version, or the notice period in seconds' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (chain, block_number, transaction_hash, contract, change, new_value)
COMMENT 'Every change to the code, verifiers, governance, pauses and upgrade schedule of the Lighter contracts, and desert mode';

CREATE TABLE int_lighter_contract_change ON CLUSTER '{cluster}' AS int_lighter_contract_change_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lighter_contract_change_local,
    cityHash64(chain, block_number)
);
