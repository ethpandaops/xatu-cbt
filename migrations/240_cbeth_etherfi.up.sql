CREATE TABLE int_cbeth_supply_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'Supply change: mint or burn',
    `minter` String COMMENT 'The Coinbase minter that minted or burned the cbETH, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `account` String COMMENT 'The address that received minted cbETH, or the minter for a burn, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `amount_wei` UInt256 COMMENT 'cbETH minted or burned, in wei' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the execution block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'Coinbase cbETH mints and burns on Ethereum mainnet. Coinbase wraps and unwraps staked ETH off chain, so these are the only on-chain deposit and withdrawal flows cbETH has';

CREATE TABLE int_cbeth_supply_event ON CLUSTER '{cluster}' AS int_cbeth_supply_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_cbeth_supply_event_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE int_cbeth_exchange_rate_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `oracle` String COMMENT 'The oracle address that set the rate, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `exchange_rate_wei` UInt256 COMMENT 'ETH per cbETH as set on chain, scaled by 1e18' CODEC(ZSTD(1)),
    `share_rate` Float64 COMMENT 'ETH per cbETH' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the execution block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'Coinbase cbETH exchange rate updates (ExchangeRateUpdated) on Ethereum mainnet';

CREATE TABLE int_cbeth_exchange_rate ON CLUSTER '{cluster}' AS int_cbeth_exchange_rate_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_cbeth_exchange_rate_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE int_etherfi_deposit_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `account` String COMMENT 'The address credited with the eETH, lowercase 0x-prefixed. Deposits made through DepositAdapter or MembershipManager name that contract' CODEC(ZSTD(1)),
    `source` LowCardinality(String) COMMENT 'Source of funds: undefined, eeth, ether_fan or delegated_staking. Empty for deposits before November 2023, which had none',
    `referral` String COMMENT 'Referral address, lowercase 0x-prefixed. Empty for deposits before November 2023' CODEC(ZSTD(1)),
    `amount_wei` UInt256 COMMENT 'Value deposited, in wei. Liquifier deposits of stETH and other tokens count at their ETH value' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the execution block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'ether.fi LiquidityPool deposits on Ethereum mainnet, excluding the protocol fee minted at each rebase';

CREATE TABLE int_etherfi_deposit ON CLUSTER '{cluster}' AS int_etherfi_deposit_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_etherfi_deposit_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE int_etherfi_supply_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `token` LowCardinality(String) COMMENT 'Token whose supply changed: eeth or weeth',
    `event_name` LowCardinality(String) COMMENT 'Supply change: mint or burn',
    `account` String COMMENT 'The address the tokens were minted to or burned from, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `amount_wei` UInt256 COMMENT 'Tokens minted or burned, in wei. eETH counts in ETH at the current share rate, weETH in eETH shares' CODEC(ZSTD(1)),
    `shares` UInt256 COMMENT 'eETH shares minted or burned. For weETH, equal to amount_wei' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the execution block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'ether.fi eETH share and weETH mints and burns on Ethereum mainnet';

CREATE TABLE int_etherfi_supply_event ON CLUSTER '{cluster}' AS int_etherfi_supply_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_etherfi_supply_event_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE int_etherfi_withdrawal_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'requested, finalized, claimed, cancelled, invalidated, validated, seized, redeemed or withdrawn',
    `withdrawal_path` LowCardinality(String) COMMENT 'withdraw_request_nft (the standard queue), priority_queue, instant_redemption, or liquidity_pool for direct withdrawals before November 2023',
    `request_id` String COMMENT 'withdraw_request_nft: the NFT token ID, and for finalized the highest finalized ID, which repeats when a report finalizes nothing new. priority_queue: the 0x-prefixed request hash. Empty otherwise' CODEC(ZSTD(1)),
    `account` String COMMENT 'Request owner, the receiver of an instant redemption, or the recipient of a direct withdrawal, lowercase 0x-prefixed. Empty when the event names none' CODEC(ZSTD(1)),
    `eeth_amount_wei` UInt256 COMMENT 'eETH requested, finalized, cancelled, invalidated or redeemed (before fees), in wei. 0 for claims, direct withdrawals and NFT finalizations' CODEC(ZSTD(1)),
    `eeth_shares` UInt256 COMMENT 'eETH shares locked by the request, or burned at the claim' CODEC(ZSTD(1)),
    `eth_amount_wei` UInt256 COMMENT 'Claimed or withdrawn: ETH paid out. Redeemed: output token paid out after fees. 0 otherwise' CODEC(ZSTD(1)),
    `fee_wei` UInt256 COMMENT 'Fee taken, in eETH wei: a request fee recorded at creation or charged at the claim, or the exit fee of an instant redemption' CODEC(ZSTD(1)),
    `output_token` String COMMENT 'Redeemed: the token paid out, 0xeeee...eeee for ETH. Empty otherwise' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the execution block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block. NFT finalizations emit no event and use the EtherFiAdmin AdminOperationsExecuted log of the same transaction' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_block_number, log_index, event_name)
COMMENT 'ether.fi withdrawal lifecycle on Ethereum mainnet: WithdrawRequestNFT and PriorityWithdrawalQueue requests, finalizations and claims, EtherFiRedemptionManager instant redemptions, and LiquidityPool direct withdrawals before November 2023';

CREATE TABLE int_etherfi_withdrawal_event ON CLUSTER '{cluster}' AS int_etherfi_withdrawal_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_etherfi_withdrawal_event_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE int_etherfi_exchange_rate_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `total_pooled_ether_wei` UInt256 COMMENT 'ETH backing eETH after the rebase, in wei' CODEC(ZSTD(1)),
    `total_shares` UInt256 COMMENT 'eETH shares outstanding after the rebase' CODEC(ZSTD(1)),
    `share_rate` Float64 COMMENT 'ETH per eETH share, which is also ETH per weETH' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the execution block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'ether.fi LiquidityPool rebases (oracle reports) on Ethereum mainnet, with the eETH share rate';

CREATE TABLE int_etherfi_exchange_rate ON CLUSTER '{cluster}' AS int_etherfi_exchange_rate_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_etherfi_exchange_rate_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE int_etherfi_node_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `node_address` String COMMENT 'The EtherFiNode contract address, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'Event that named the node: stake_deposit, node_deployed, validator_created or pubkey_linked',
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Timestamp of the execution block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (node_address, event_block_number, log_index)
COMMENT 'ether.fi EtherFiNode contracts on Ethereum mainnet, one row per StakingManager or EtherFiNodesManager event that names one. ether.fi validators have a withdrawal address that is one of these nodes or an EigenPod a node owns';

CREATE TABLE int_etherfi_node ON CLUSTER '{cluster}' AS int_etherfi_node_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_etherfi_node_local,
    cityHash64(node_address)
);
