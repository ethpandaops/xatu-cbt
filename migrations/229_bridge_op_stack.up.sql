CREATE TABLE dim_bridge_contract_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the contract bridges to, such as op_mainnet, base, unichain or arbitrum_one' CODEC(ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'Bridge protocol family, such as op_stack or arbitrum' CODEC(ZSTD(1)),
    `role` LowCardinality(String) COMMENT 'What the contract does for the bridge, such as portal, eth_lockbox or dispute_game_factory' CODEC(ZSTD(1)),
    `address` String COMMENT 'Contract address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `start_block` UInt32 COMMENT 'First block the contract held this role (inclusive)' CODEC(DoubleDelta, ZSTD(1)),
    `end_block` Nullable(UInt32) COMMENT 'Last block the contract held this role (inclusive), or null while it still does' CODEC(ZSTD(1)),
    `holds_eth` Bool COMMENT 'Whether the contract holds bridged ETH between start_block and end_block' CODEC(ZSTD(1)),
    `holds_tokens` Bool COMMENT 'Whether the contract holds bridged ERC-20 tokens between start_block and end_block' CODEC(ZSTD(1)),
    `shared_with` Array(LowCardinality(String)) COMMENT 'Other chains served by the same contract, which is listed once under chain' CODEC(ZSTD(1)),
    `label` String COMMENT 'Human-readable contract name' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (chain, role, address, start_block)
COMMENT 'Bridge contracts on this network: one row per contract, role and block range';

CREATE TABLE dim_bridge_contract ON CLUSTER '{cluster}' AS dim_bridge_contract_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_bridge_contract_local,
    cityHash64(chain, role, address)
);

CREATE TABLE int_op_portal_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `portal` String COMMENT 'OptimismPortal proxy that emitted the event, lowercase 0x-prefixed. dim_bridge_contract names the chain of the portals it lists' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'transaction_deposited, withdrawal_proven, withdrawal_proven_extension1 or withdrawal_finalized' CODEC(ZSTD(1)),
    `withdrawal_hash` Nullable(FixedString(66)) COMMENT 'Withdrawal hash, for withdrawal events' CODEC(ZSTD(1)),
    `from_address` Nullable(String) COMMENT 'Deposit sender, or the L2 sender of a proven withdrawal' CODEC(ZSTD(1)),
    `to_address` Nullable(String) COMMENT 'Deposit recipient on L2, or the L1 target of a proven withdrawal' CODEC(ZSTD(1)),
    `proof_submitter` Nullable(String) COMMENT 'Account that submitted the proof, for withdrawal_proven_extension1' CODEC(ZSTD(1)),
    `success` Nullable(Bool) COMMENT 'Whether the withdrawal call succeeded, for withdrawal_finalized' CODEC(ZSTD(1)),
    `topic3` Nullable(String) COMMENT 'Fourth topic as emitted, such as the deposit version' CODEC(ZSTD(1)),
    `data` Nullable(String) COMMENT 'Event data as emitted, 0x-prefixed hex' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, transaction_hash, log_index)
COMMENT 'Deposit and withdrawal events of every OP Stack OptimismPortal on L1, with their fields decoded';

CREATE TABLE int_op_portal_event ON CLUSTER '{cluster}' AS int_op_portal_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_op_portal_event_local,
    cityHash64(block_number)
);

CREATE TABLE int_op_withdrawal_proof_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the WithdrawalProven event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that proved the withdrawal' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the WithdrawalProven event in the block' CODEC(ZSTD(1)),
    `portal` String COMMENT 'OptimismPortal proxy, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `withdrawal_hash` FixedString(66) COMMENT 'Withdrawal hash, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `withdrawal_sender` String COMMENT 'L2 sender of the withdrawal, from the event' CODEC(ZSTD(1)),
    `withdrawal_target` String COMMENT 'L1 target of the withdrawal, from the event' CODEC(ZSTD(1)),
    `proof_submitter` Nullable(String) COMMENT 'Submitter from WithdrawalProvenExtension1, null before portals emitted it' CODEC(ZSTD(1)),
    `caller` Nullable(String) COMMENT 'Account that called the portal, from the call trace' CODEC(ZSTD(1)),
    `decoded` Bool COMMENT 'Whether a proveWithdrawalTransaction call for this withdrawal was found and decoded' CODEC(ZSTD(1)),
    `hash_matches` Bool COMMENT 'Whether the decoded withdrawal re-hashes to withdrawal_hash' CODEC(ZSTD(1)),
    `withdrawal_nonce` Nullable(UInt256) COMMENT 'Withdrawal nonce from the calldata, with its version in the top two bytes' CODEC(ZSTD(1)),
    `nonce_version` Nullable(UInt16) COMMENT 'Version in the top two bytes of the nonce: 1 for messages from L2ToL1MessagePasser' CODEC(ZSTD(1)),
    `withdrawal_value` Nullable(UInt256) COMMENT 'ETH value of the withdrawal in wei' CODEC(ZSTD(1)),
    `withdrawal_gas_limit` Nullable(UInt256) COMMENT 'Gas limit of the withdrawal call' CODEC(ZSTD(1)),
    `withdrawal_data_size` Nullable(UInt32) COMMENT 'Length of the withdrawal calldata in bytes' CODEC(ZSTD(1)),
    `withdrawal_data_selector` Nullable(String) COMMENT 'First four bytes of the withdrawal calldata, when it has them' CODEC(ZSTD(1)),
    `proof_index` Nullable(UInt64) COMMENT 'Second argument of the call: the dispute game index with fault proofs, the L2OutputOracle output index before' CODEC(ZSTD(1)),
    `dispute_game_factory` Nullable(String) COMMENT 'DisputeGameFactory the portal looked the game up in, from the call trace' CODEC(ZSTD(1)),
    `dispute_game_address` Nullable(String) COMMENT 'Dispute game the proof used, as gameAtIndex returned it to the portal' CODEC(ZSTD(1)),
    `l2_output_oracle` Nullable(String) COMMENT 'L2OutputOracle the portal read the output from, for proofs before fault proofs' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, transaction_hash, log_index)
COMMENT 'Every withdrawal proof on an OP Stack portal, with the withdrawal decoded from the call that proved it';

CREATE TABLE int_op_withdrawal_proof ON CLUSTER '{cluster}' AS int_op_withdrawal_proof_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_op_withdrawal_proof_local,
    cityHash64(block_number)
);

CREATE TABLE int_op_withdrawal_finalization_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the WithdrawalFinalized event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that finalized the withdrawal' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the WithdrawalFinalized event in the block' CODEC(ZSTD(1)),
    `portal` String COMMENT 'OptimismPortal proxy, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `withdrawal_hash` FixedString(66) COMMENT 'Withdrawal hash, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `success` Bool COMMENT 'Whether the withdrawal call succeeded' CODEC(ZSTD(1)),
    `caller` Nullable(String) COMMENT 'Account that called the portal, from the call trace' CODEC(ZSTD(1)),
    `proof_submitter` Nullable(String) COMMENT 'Submitter whose proof the finalization used: the caller, or the address passed to finalizeWithdrawalTransactionExternalProof' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, transaction_hash, log_index)
COMMENT 'Every withdrawal finalization on an OP Stack portal, with the proof submitter it used from the call that made it';

CREATE TABLE int_op_withdrawal_finalization ON CLUSTER '{cluster}' AS int_op_withdrawal_finalization_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_op_withdrawal_finalization_local,
    cityHash64(block_number)
);

CREATE TABLE int_op_dispute_game_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `factory` String COMMENT 'DisputeGameFactory proxy, lowercase 0x-prefixed. dim_bridge_contract names the chain of the factories it lists' CODEC(ZSTD(1)),
    `game_address` String COMMENT 'Dispute game proxy, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `game_type` UInt32 COMMENT 'Game type' CODEC(ZSTD(1)),
    `root_claim` FixedString(66) COMMENT 'Root claim the game was created with' CODEC(ZSTD(1)),
    `l2_sequence_number` Nullable(UInt64) COMMENT 'First word of the game extra data: the L2 block number, or the L2 timestamp for super-root games' CODEC(ZSTD(1)),
    `creator` Nullable(String) COMMENT 'Account that called the factory, from the call trace' CODEC(ZSTD(1)),
    `bond` Nullable(UInt256) COMMENT 'Bond paid to create the game, in wei' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the DisputeGameCreated event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that created the game' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the DisputeGameCreated event in the block' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (factory, block_number, log_index)
COMMENT 'Every dispute game created by an OP Stack DisputeGameFactory on L1';

CREATE TABLE int_op_dispute_game ON CLUSTER '{cluster}' AS int_op_dispute_game_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_op_dispute_game_local,
    cityHash64(factory)
);

CREATE TABLE int_op_dispute_game_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `game_address` String COMMENT 'Dispute game proxy, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'move or resolved' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `parent_index` Nullable(UInt64) COMMENT 'Claim a move counters, for moves' CODEC(ZSTD(1)),
    `claim` Nullable(FixedString(66)) COMMENT 'Claim posted, for moves' CODEC(ZSTD(1)),
    `claimant` Nullable(String) COMMENT 'Account that posted the claim, for moves' CODEC(ZSTD(1)),
    `status` Nullable(UInt8) COMMENT 'Resolved status: 1 challenger wins, 2 defender wins' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (game_address, block_number, log_index)
COMMENT 'Moves and resolutions of OP Stack dispute games';

CREATE TABLE int_op_dispute_game_event ON CLUSTER '{cluster}' AS int_op_dispute_game_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_op_dispute_game_event_local,
    cityHash64(game_address)
);

CREATE TABLE int_op_deposit_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the TransactionDeposited event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that made the deposit' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `portal` String COMMENT 'OptimismPortal proxy, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `from_address` String COMMENT 'Sender of the L2 transaction, aliased when a contract sent it' CODEC(ZSTD(1)),
    `to_address` String COMMENT 'Recipient of the L2 transaction' CODEC(ZSTD(1)),
    `version` UInt64 COMMENT 'Deposit encoding version' CODEC(ZSTD(1)),
    `mint` Nullable(UInt256) COMMENT 'ETH minted on L2 in wei, for version 0' CODEC(ZSTD(1)),
    `value` Nullable(UInt256) COMMENT 'ETH value of the L2 call in wei, for version 0' CODEC(ZSTD(1)),
    `gas_limit` Nullable(UInt64) COMMENT 'L2 gas limit, for version 0' CODEC(ZSTD(1)),
    `is_creation` Nullable(Bool) COMMENT 'Whether the L2 transaction creates a contract, for version 0' CODEC(ZSTD(1)),
    `data_size` Nullable(UInt32) COMMENT 'Length of the L2 calldata in bytes, for version 0' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, transaction_hash, log_index)
COMMENT 'Every deposit into an OP Stack chain through its portal on L1';

CREATE TABLE int_op_deposit ON CLUSTER '{cluster}' AS int_op_deposit_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_op_deposit_local,
    cityHash64(block_number)
);

CREATE TABLE int_op_standard_bridge_transfer_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `direction` LowCardinality(String) COMMENT 'deposit for L1 to L2, withdrawal for L2 to L1' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the event' CODEC(DoubleDelta, ZSTD(1)),
    `block_date_time` DateTime COMMENT 'Timestamp of the block' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `bridge` String COMMENT 'L1StandardBridge proxy, lowercase 0x-prefixed. dim_bridge_contract names the chain of the bridges it lists' CODEC(ZSTD(1)),
    `token_address` Nullable(String) COMMENT 'L1 token, or null for ETH' CODEC(ZSTD(1)),
    `l2_token_address` Nullable(String) COMMENT 'L2 token, or null for ETH' CODEC(ZSTD(1)),
    `amount` UInt256 COMMENT 'Amount in the token base unit, or wei for ETH' CODEC(ZSTD(1)),
    `from_address` String COMMENT 'Sender: on L1 for deposits, on L2 for withdrawals' CODEC(ZSTD(1)),
    `to_address` String COMMENT 'Recipient: on L2 for deposits, on L1 for withdrawals' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (block_number, transaction_hash, log_index)
COMMENT 'ETH and ERC-20 deposits and finalized withdrawals through every OP Stack L1StandardBridge on L1';

CREATE TABLE int_op_standard_bridge_transfer ON CLUSTER '{cluster}' AS int_op_standard_bridge_transfer_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_op_standard_bridge_transfer_local,
    cityHash64(block_number)
);

CREATE TABLE fct_op_dispute_game_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain of the factory, such as op_mainnet or base' CODEC(ZSTD(1)),
    `shared_with` Array(LowCardinality(String)) COMMENT 'Other chains whose withdrawals the factory games secure' CODEC(ZSTD(1)),
    `factory` String COMMENT 'DisputeGameFactory proxy, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `game_index` UInt64 COMMENT 'Position of the game in the factory' CODEC(ZSTD(1)),
    `game_address` String COMMENT 'Dispute game proxy, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `game_type` UInt32 COMMENT 'Game type' CODEC(ZSTD(1)),
    `root_claim` FixedString(66) COMMENT 'Root claim the game was created with' CODEC(ZSTD(1)),
    `l2_sequence_number` Nullable(UInt64) COMMENT 'L2 block number, or L2 timestamp for super-root games' CODEC(ZSTD(1)),
    `creator` Nullable(String) COMMENT 'Account that called the factory' CODEC(ZSTD(1)),
    `bond` Nullable(UInt256) COMMENT 'Bond paid to create the game, in wei' CODEC(ZSTD(1)),
    `created_block_number` UInt32 COMMENT 'Block the game was created in' CODEC(DoubleDelta, ZSTD(1)),
    `created_date_time` DateTime COMMENT 'Timestamp of that block' CODEC(DoubleDelta, ZSTD(1)),
    `move_count` UInt32 COMMENT 'Counter-claims posted against the root claim and later claims' CODEC(ZSTD(1)),
    `last_move_date_time` Nullable(DateTime) COMMENT 'Timestamp of the block of the latest move' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'in_progress, challenger_wins or defender_wins' CODEC(ZSTD(1)),
    `resolved_block_number` Nullable(UInt32) COMMENT 'Block the game resolved in' CODEC(ZSTD(1)),
    `resolved_date_time` Nullable(DateTime) COMMENT 'Timestamp of that block' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (factory, game_address)
SETTINGS
    deduplicate_merge_projection_mode = 'rebuild',
    lightweight_mutation_projection_mode = 'rebuild'
COMMENT 'Current state of every dispute game of the OP Stack chains in dim_bridge_contract: one row per game';

CREATE TABLE fct_op_dispute_game ON CLUSTER '{cluster}' AS fct_op_dispute_game_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_op_dispute_game_local,
    cityHash64(factory)
);

ALTER TABLE fct_op_dispute_game_local ON CLUSTER '{cluster}'
ADD PROJECTION p_by_created_date_time
(
    SELECT *
    ORDER BY (`created_date_time`)
);

CREATE TABLE fct_op_withdrawal_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'OP Stack chain, such as op_mainnet, base or unichain' CODEC(ZSTD(1)),
    `withdrawal_hash` FixedString(66) COMMENT 'Withdrawal hash, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `withdrawal_sender` Nullable(String) COMMENT 'L2 sender, from the latest proof' CODEC(ZSTD(1)),
    `withdrawal_target` Nullable(String) COMMENT 'L1 target, from the latest proof' CODEC(ZSTD(1)),
    `withdrawal_value` Nullable(UInt256) COMMENT 'ETH value in wei, from the latest decoded proof' CODEC(ZSTD(1)),
    `withdrawal_gas_limit` Nullable(UInt256) COMMENT 'Gas limit, from the latest decoded proof' CODEC(ZSTD(1)),
    `withdrawal_data_size` Nullable(UInt32) COMMENT 'Calldata length in bytes, from the latest decoded proof' CODEC(ZSTD(1)),
    `nonce_version` Nullable(UInt16) COMMENT 'Nonce version from the latest decoded proof: 1 for messages from L2ToL1MessagePasser' CODEC(ZSTD(1)),
    `hash_matches` Nullable(Bool) COMMENT 'Whether the latest decoded proof re-hashes to withdrawal_hash' CODEC(ZSTD(1)),
    `proof_count` UInt32 COMMENT 'WithdrawalProven events for this withdrawal' CODEC(ZSTD(1)),
    `proof_submitters` Array(String) COMMENT 'Distinct proof submitters, or callers before submitters were emitted' CODEC(ZSTD(1)),
    `first_proven_block_number` Nullable(UInt32) COMMENT 'Block of the first proof' CODEC(ZSTD(1)),
    `first_proven_date_time` Nullable(DateTime) COMMENT 'Timestamp of the first proof' CODEC(ZSTD(1)),
    `last_proven_block_number` Nullable(UInt32) COMMENT 'Block of the latest proof' CODEC(ZSTD(1)),
    `last_proven_date_time` Nullable(DateTime) COMMENT 'Timestamp of the latest proof' CODEC(ZSTD(1)),
    `last_proof_transaction_hash` Nullable(FixedString(66)) COMMENT 'Transaction of the latest proof' CODEC(ZSTD(1)),
    `dispute_game_address` Nullable(String) COMMENT 'Dispute game of the proof the finalization used once finalized, or of the latest proof before' CODEC(ZSTD(1)),
    `dispute_game_status` Nullable(String) COMMENT 'Status of that game: in_progress, challenger_wins or defender_wins' CODEC(ZSTD(1)),
    `dispute_game_move_count` Nullable(UInt32) COMMENT 'Moves posted in that game' CODEC(ZSTD(1)),
    `latest_proof_dispute_game_address` Nullable(String) COMMENT 'Dispute game of the latest proof' CODEC(ZSTD(1)),
    `latest_proof_dispute_game_status` Nullable(String) COMMENT 'Status of that game: in_progress, challenger_wins or defender_wins' CODEC(ZSTD(1)),
    `finalized` Bool COMMENT 'Whether a WithdrawalFinalized event was emitted' CODEC(ZSTD(1)),
    `finalized_success` Nullable(Bool) COMMENT 'Whether the finalized withdrawal call succeeded' CODEC(ZSTD(1)),
    `finalized_block_number` Nullable(UInt32) COMMENT 'Block of the finalization' CODEC(ZSTD(1)),
    `finalized_date_time` Nullable(DateTime) COMMENT 'Timestamp of the finalization' CODEC(ZSTD(1)),
    `finalized_transaction_hash` Nullable(FixedString(66)) COMMENT 'Transaction of the finalization' CODEC(ZSTD(1)),
    `finalized_proof_submitter` Nullable(String) COMMENT 'Submitter whose proof the finalization used, on OptimismPortal2' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (chain, withdrawal_hash)
SETTINGS
    allow_nullable_key = 1,
    deduplicate_merge_projection_mode = 'rebuild',
    lightweight_mutation_projection_mode = 'rebuild'
COMMENT 'Current state of every withdrawal of the OP Stack chains in dim_bridge_contract seen on L1: one row per withdrawal hash';

CREATE TABLE fct_op_withdrawal ON CLUSTER '{cluster}' AS fct_op_withdrawal_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_op_withdrawal_local,
    cityHash64(chain, withdrawal_hash)
);

ALTER TABLE fct_op_withdrawal_local ON CLUSTER '{cluster}'
ADD PROJECTION p_by_last_proven_date_time
(
    SELECT *
    ORDER BY (`last_proven_date_time`)
);
