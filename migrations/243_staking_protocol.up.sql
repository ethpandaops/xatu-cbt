CREATE TABLE int_rocketpool_reth_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'minted (ETH deposited for rETH) or burned (rETH burned for ETH)',
    `account` String COMMENT 'Address the rETH was minted to or burned from, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `reth_amount_wei` UInt256 COMMENT 'rETH minted or burned, in wei' CODEC(ZSTD(1)),
    `eth_amount_wei` UInt256 COMMENT 'ETH deposited or paid out, in wei' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'Rocket Pool rETH mints and burns, from the TokensMinted and TokensBurned events of the rETH token';

CREATE TABLE int_rocketpool_reth_event ON CLUSTER '{cluster}' AS int_rocketpool_reth_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_rocketpool_reth_event_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE int_rocketpool_network_balance_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `balances_block_number` UInt64 COMMENT 'Execution block the submitted balances were taken at' CODEC(DoubleDelta, ZSTD(1)),
    `total_eth_wei` UInt256 COMMENT 'ETH backing rETH, in wei' CODEC(ZSTD(1)),
    `staking_eth_wei` UInt256 COMMENT 'ETH staked by Rocket Pool validators, in wei' CODEC(ZSTD(1)),
    `reth_supply_wei` UInt256 COMMENT 'rETH supply, in wei' CODEC(ZSTD(1)),
    `share_rate` Float64 COMMENT 'ETH per rETH' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'Rocket Pool network balances the oracle DAO submitted, from the BalancesUpdated events of every RocketNetworkBalances version, with the rETH rate';

CREATE TABLE int_rocketpool_network_balance ON CLUSTER '{cluster}' AS int_rocketpool_network_balance_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_rocketpool_network_balance_local,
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

CREATE TABLE int_etherfi_liquifier_deposit_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `account` String COMMENT 'Address that deposited, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `eeth_amount_wei` UInt256 COMMENT 'eETH minted for the deposit, in wei, one ETH each' CODEC(ZSTD(1)),
    `from_token` String COMMENT 'Token deposited, lowercase 0x-prefixed, such as stETH 0xae7ab96520de3a18e5e111b5eaab095312d7fe84' CODEC(ZSTD(1)),
    `is_restaked` Bool COMMENT 'Whether the Liquifier restaked the deposited token',
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'Staking tokens deposited into ether.fi through its Liquifier for eETH, from Liquified events';

CREATE TABLE int_etherfi_liquifier_deposit ON CLUSTER '{cluster}' AS int_etherfi_liquifier_deposit_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_etherfi_liquifier_deposit_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE fct_staking_protocol_rate_update_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block the rate was updated in' CODEC(DoubleDelta, ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'Staking protocol: lido, etherfi, cbeth or rocketpool',
    `token` LowCardinality(String) COMMENT 'The protocol token: steth, eeth, cbeth or reth',
    `share_rate` Float64 COMMENT 'ETH per share for the rebasing tokens, which equals ETH per wrapped token (wstETH for steth, weETH for eeth), and ETH per token for cbeth and reth' CODEC(ZSTD(1)),
    `total_pooled_ether_wei` Nullable(UInt256) COMMENT 'ETH backing the token after the update, in wei. NULL when the protocol publishes only the rate (cbeth)' CODEC(ZSTD(1)),
    `total_shares` Nullable(UInt256) COMMENT 'Shares (steth, eeth) or tokens (reth) outstanding after the update, in 18-decimal units. NULL when the protocol publishes only the rate (cbeth)' CODEC(ZSTD(1)),
    `apr` Nullable(Float64) COMMENT 'Annualised change of the rate since the protocol''s previous update. 0.03 is 3%. For lido, the APR the oracle report states over its own period. NULL for the first update' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(event_date_time)
ORDER BY (event_date_time, protocol, event_block_number, log_index)
COMMENT 'Exchange rate updates of every staking protocol: Lido oracle reports, ether.fi rebases, cbETH oracle updates and Rocket Pool balance submissions';

CREATE TABLE fct_staking_protocol_rate_update ON CLUSTER '{cluster}' AS fct_staking_protocol_rate_update_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_staking_protocol_rate_update_local,
    cityHash64(event_date_time, protocol)
);

CREATE TABLE fct_staking_protocol_rate_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'Staking protocol: lido, etherfi, cbeth or rocketpool',
    `token` LowCardinality(String) COMMENT 'The protocol token: steth, eeth, cbeth or reth',
    `share_rate` Float64 COMMENT 'Latest rate at the end of the day, or now for today: ETH per share for the rebasing tokens, which equals ETH per wrapped token (wstETH for steth, weETH for eeth), and ETH per token for cbeth and reth' CODEC(ZSTD(1)),
    `last_update_date_time` DateTime COMMENT 'Time of the latest rate update at the end of the day' CODEC(DoubleDelta, ZSTD(1)),
    `total_pooled_ether_wei` Nullable(UInt256) COMMENT 'ETH backing the token at the end of the day, in wei. NULL when the protocol publishes only the rate' CODEC(ZSTD(1)),
    `total_shares` Nullable(UInt256) COMMENT 'Shares (steth, eeth) or tokens (reth) outstanding at the end of the day, in 18-decimal units. NULL when the protocol publishes only the rate (cbeth)' CODEC(ZSTD(1)),
    `apr_7d` Nullable(Float64) COMMENT 'Annualised change between the rate update in effect at the end of the day and the one in effect 7 days earlier, over the time between those updates. 0.03 is 3%. NULL without a rate 7 days earlier or without a newer update since' CODEC(ZSTD(1)),
    `apr_30d` Nullable(Float64) COMMENT 'Annualised change between the rate update in effect at the end of the day and the one in effect 30 days earlier, over the time between those updates. NULL without a rate 30 days earlier or without a newer update since' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, protocol, token)
COMMENT 'Staking protocol exchange rates per day, from each protocol''s first rate update to today, with 7 and 30 day APR';

CREATE TABLE fct_staking_protocol_rate_daily ON CLUSTER '{cluster}' AS fct_staking_protocol_rate_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_staking_protocol_rate_daily_local,
    cityHash64(day_start_date, protocol)
);

CREATE TABLE fct_staking_protocol_withdrawal_request_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'Staking protocol: lido or etherfi, the protocols with a withdrawal queue',
    `queue` LowCardinality(String) COMMENT 'Withdrawal queue: withdrawal_queue (Lido), withdraw_request_nft or priority_queue (ether.fi)',
    `request_id` String COMMENT 'Request ID within the queue: a number for Lido and the ether.fi NFT queue, a 0x hash for the ether.fi priority queue' CODEC(ZSTD(1)),
    `token` LowCardinality(String) COMMENT 'Token the request is in: steth or eeth',
    `account` String COMMENT 'Owner of the request, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `requested_amount_wei` UInt256 COMMENT 'stETH or eETH requested, in wei' CODEC(ZSTD(1)),
    `requested_shares` UInt256 COMMENT 'Shares locked by the request, in 18-decimal units' CODEC(ZSTD(1)),
    `requested_block_number` UInt64 COMMENT 'Execution block number of the request' CODEC(DoubleDelta, ZSTD(1)),
    `requested_date_time` DateTime COMMENT 'Wall clock time of the block of the request' CODEC(DoubleDelta, ZSTD(1)),
    `finalized_date_time` Nullable(DateTime) COMMENT 'When the request was finalized: the first finalization reaching its ID, or its own finalization in the priority queue. NULL until then' CODEC(ZSTD(1)),
    `claimed_date_time` Nullable(DateTime) COMMENT 'When the request was claimed. NULL until then' CODEC(ZSTD(1)),
    `claimed_eth_wei` Nullable(UInt256) COMMENT 'ETH paid at the claim, in wei. NULL until claimed' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'pending, finalized, claimed, cancelled, invalidated or seized',
    `closed_date_time` Nullable(DateTime) COMMENT 'When the request stopped waiting for finalization: its finalization, or its cancellation, invalidation or seizure if that came first. NULL while open' CODEC(ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Transaction hash of the request' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY tuple()
ORDER BY (protocol, queue, requested_block_number, request_id)
COMMENT 'Withdrawal requests of every staking protocol queue, one row per request with when it was finalized and claimed. Each queue keeps its own finalization rule';

CREATE TABLE fct_staking_protocol_withdrawal_request ON CLUSTER '{cluster}' AS fct_staking_protocol_withdrawal_request_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_staking_protocol_withdrawal_request_local,
    cityHash64(protocol, queue, request_id)
);

CREATE TABLE fct_staking_protocol_withdrawal_queue_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'Staking protocol: lido or etherfi, the protocols with a withdrawal queue',
    `queue` LowCardinality(String) COMMENT 'Withdrawal queue: withdrawal_queue (Lido), withdraw_request_nft or priority_queue (ether.fi)',
    `token` LowCardinality(String) COMMENT 'Token the queue holds: steth or eeth',
    `requests` UInt32 COMMENT 'Requests made on the day' CODEC(ZSTD(1)),
    `requested_amount_wei` UInt256 COMMENT 'stETH or eETH requested on the day, in wei' CODEC(ZSTD(1)),
    `finalized` UInt32 COMMENT 'Requests finalized on the day' CODEC(ZSTD(1)),
    `finalized_amount_wei` UInt256 COMMENT 'stETH or eETH of the requests finalized on the day, in wei' CODEC(ZSTD(1)),
    `claimed` UInt32 COMMENT 'Requests claimed on the day' CODEC(ZSTD(1)),
    `claimed_eth_wei` UInt256 COMMENT 'ETH paid at claims on the day, in wei' CODEC(ZSTD(1)),
    `open_requests` UInt32 COMMENT 'Requests waiting for finalization at the end of the day' CODEC(ZSTD(1)),
    `open_amount_wei` UInt256 COMMENT 'Token amount waiting for finalization at the end of the day, in wei' CODEC(ZSTD(1)),
    `oldest_open_request_date_time` Nullable(DateTime) COMMENT 'When the oldest request still waiting at the end of the day was made. NULL when none is waiting' CODEC(ZSTD(1)),
    `finalize_wait_seconds_p50` Nullable(Int64) COMMENT 'Median seconds from request to finalization, for requests finalized on the day. NULL without one' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, protocol, queue, token)
COMMENT 'Staking protocol withdrawal queues per day, from each queue''s first request to today: requests, finalizations and claims, and what was waiting for finalization at the end of the day';

CREATE TABLE fct_staking_protocol_withdrawal_queue_daily ON CLUSTER '{cluster}' AS fct_staking_protocol_withdrawal_queue_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_staking_protocol_withdrawal_queue_daily_local,
    cityHash64(day_start_date, protocol, queue)
);

CREATE TABLE fct_staking_protocol_flow_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'Staking protocol: lido, etherfi or rocketpool. cbETH has no on-chain deposits or withdrawals',
    `deposit_count` UInt32 COMMENT 'Deposits on the day' CODEC(ZSTD(1)),
    `deposited_wei` UInt256 COMMENT 'ETH deposited on the day, in wei, including other staking tokens deposited at their ETH value (deposited_from_lst_wei). rETH deposits are net of Rocket Pool''s deposit fee. Subtract deposited_from_lst_wei before summing across protocols, since the protocol that minted the token already counted that ETH' CODEC(ZSTD(1)),
    `deposited_from_lst_wei` UInt256 COMMENT 'Part of deposited_wei that arrived as another staking token, such as stETH deposited through the ether.fi Liquifier, in wei of ETH value. 0 for protocols that only take ETH' CODEC(ZSTD(1)),
    `withdrawal_requested_count` UInt32 COMMENT 'Queued withdrawal requests made on the day. Always 0 for rocketpool, which has no queue' CODEC(ZSTD(1)),
    `withdrawal_requested_wei` UInt256 COMMENT 'stETH or eETH requested for withdrawal on the day, in wei, worth about one ETH each. Always 0 for rocketpool, which has no queue' CODEC(ZSTD(1)),
    `withdrawal_finalized_count` UInt32 COMMENT 'Queued withdrawal requests finalized on the day. Always 0 for rocketpool, which has no queue' CODEC(ZSTD(1)),
    `withdrawal_finalized_wei` UInt256 COMMENT 'stETH or eETH of the requests finalized on the day, in wei' CODEC(ZSTD(1)),
    `withdrawal_claimed_count` UInt32 COMMENT 'Claims and instant payouts on the day' CODEC(ZSTD(1)),
    `withdrawal_claimed_wei` UInt256 COMMENT 'ETH paid out on the day by claims and instant payouts (rETH burns, ether.fi redemptions in ETH), in wei' CODEC(ZSTD(1)),
    `net_flow_wei` Int256 COMMENT 'ETH deposited minus ETH paid out on the day, in wei. Subtract deposited_from_lst_wei before summing across protocols' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, protocol)
COMMENT 'Staking protocol flows per day, from each protocol''s first flow to today: ETH deposited, withdrawal requests, finalizations and ETH paid out';

CREATE TABLE fct_staking_protocol_flow_daily ON CLUSTER '{cluster}' AS fct_staking_protocol_flow_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_staking_protocol_flow_daily_local,
    cityHash64(day_start_date, protocol)
);

CREATE TABLE dim_staking_protocol_address_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `protocol` LowCardinality(String) COMMENT 'Staking protocol: lido, rocketpool, etherfi or eigenlayer',
    `address` String COMMENT 'Withdrawal credential address the protocol controls, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `address_type` LowCardinality(String) COMMENT 'withdrawal_vault, minipool, megapool, eigenpod or etherfi_node',
    `owner` String COMMENT 'Node operator (minipool, megapool) or pod owner (eigenpod), lowercase 0x-prefixed, empty otherwise' CODEC(ZSTD(1)),
    `is_primary` Bool COMMENT 'Whether this is the protocol the address counts under across protocols. An EigenPod owned by another protocol counts under the owner, not eigenlayer',
    `created_block_number` Nullable(UInt64) COMMENT 'Execution block number the address was created or first seen in. NULL for the Lido vault' CODEC(ZSTD(1)),
    `created_date_time` Nullable(DateTime) COMMENT 'Wall clock time the address was created or first seen. NULL for the Lido vault' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY tuple()
ORDER BY (protocol, address)
COMMENT 'Withdrawal credential addresses staking protocols control: the Lido vault, Rocket Pool minipools and megapools, EigenPods and ether.fi nodes. An address can appear under two protocols, and is_primary marks the one it counts under';

CREATE TABLE dim_staking_protocol_address ON CLUSTER '{cluster}' AS dim_staking_protocol_address_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_staking_protocol_address_local,
    cityHash64(protocol, address)
);

CREATE TABLE int_lido_node_operator_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `staking_module_id` UInt32 COMMENT 'Lido staking module: 1 (curated) or 2 (simple DVT)' CODEC(ZSTD(1)),
    `node_operator_id` UInt64 COMMENT 'Node operator ID within the module' CODEC(ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'added (NodeOperatorAdded) or name_set (NodeOperatorNameSet)',
    `name` String COMMENT 'The operator name the event set' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(event_date_time)
ORDER BY (event_block_number, log_index)
COMMENT 'Lido node operator names, from the NodeOperatorAdded and NodeOperatorNameSet events of the curated and simple DVT node operator registries';

CREATE TABLE int_lido_node_operator_event ON CLUSTER '{cluster}' AS int_lido_node_operator_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lido_node_operator_event_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE dim_lido_node_operator_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `staking_module_id` UInt32 COMMENT 'Lido staking module: 1 (curated) or 2 (simple DVT)' CODEC(ZSTD(1)),
    `node_operator_id` UInt64 COMMENT 'Node operator ID within the module' CODEC(ZSTD(1)),
    `name` String COMMENT 'The operator name, as last set on chain' CODEC(ZSTD(1)),
    `added_date_time` DateTime COMMENT 'Wall clock time of the operator''s first event, its NodeOperatorAdded' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY tuple()
ORDER BY (staking_module_id, node_operator_id)
COMMENT 'Lido node operators of the curated and simple DVT modules with their current names. Other Lido modules publish no names on chain';

CREATE TABLE dim_lido_node_operator ON CLUSTER '{cluster}' AS dim_lido_node_operator_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    dim_lido_node_operator_local,
    cityHash64(staking_module_id, node_operator_id)
);
