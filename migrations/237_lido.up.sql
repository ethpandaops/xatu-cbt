CREATE TABLE int_lido_exit_request_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `staking_module_id` UInt32 COMMENT 'Lido staking router module ID of the validator' CODEC(ZSTD(1)),
    `node_operator_id` UInt64 COMMENT 'Node operator ID within the module' CODEC(ZSTD(1)),
    `validator_index` UInt32 COMMENT 'Beacon chain index of the validator Lido asked to exit' CODEC(ZSTD(1)),
    `pubkey` String COMMENT 'Validator public key, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (validator_index, event_block_number, log_index)
COMMENT 'Validator exits Lido requested through its validators exit bus oracle, one row per ValidatorExitRequest event. A validator can be requested more than once';

CREATE TABLE int_lido_exit_request ON CLUSTER '{cluster}' AS int_lido_exit_request_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lido_exit_request_local,
    cityHash64(validator_index)
);

CREATE TABLE int_lido_deposit_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `account` String COMMENT 'Address that staked the ETH, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `amount_wei` UInt256 COMMENT 'ETH staked, in wei' CODEC(ZSTD(1)),
    `referral` String COMMENT 'Referral address given with the deposit, lowercase 0x-prefixed, the zero address when none' CODEC(ZSTD(1)),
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
COMMENT 'ETH staked with Lido for stETH, one row per Submitted event of the Lido contract';

CREATE TABLE int_lido_deposit ON CLUSTER '{cluster}' AS int_lido_deposit_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lido_deposit_local,
    cityHash64(event_block_number, log_index)
);

CREATE TABLE int_lido_withdrawal_queue_event_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `event_name` LowCardinality(String) COMMENT 'requested, finalized or claimed',
    `request_id_from` UInt64 COMMENT 'First withdrawal request ID the event covers. A finalization covers a range, the other events one request' CODEC(ZSTD(1)),
    `request_id_to` UInt64 COMMENT 'Last withdrawal request ID the event covers, inclusive' CODEC(ZSTD(1)),
    `requestor` String COMMENT 'Address that made the request, lowercase 0x-prefixed. Empty for other events' CODEC(ZSTD(1)),
    `owner` String COMMENT 'Owner of the request NFT, lowercase 0x-prefixed. Empty for finalized' CODEC(ZSTD(1)),
    `receiver` String COMMENT 'Address the claimed ETH was sent to, lowercase 0x-prefixed. Empty for other events' CODEC(ZSTD(1)),
    `steth_amount_wei` UInt256 COMMENT 'stETH requested, in wei. 0 for other events' CODEC(ZSTD(1)),
    `shares` UInt256 COMMENT 'stETH shares requested, or shares burnt by a finalization. 0 for claimed' CODEC(ZSTD(1)),
    `eth_amount_wei` UInt256 COMMENT 'ETH locked for the finalized range, or ETH claimed, in wei. 0 for requested' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block the event was emitted in' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash that emitted the event' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(event_date_time)
ORDER BY (event_name, request_id_from, event_block_number, log_index)
COMMENT 'Lido withdrawal queue requests, finalizations and claims, from WithdrawalRequested, WithdrawalsFinalized and WithdrawalClaimed events';

CREATE TABLE int_lido_withdrawal_queue_event ON CLUSTER '{cluster}' AS int_lido_withdrawal_queue_event_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_lido_withdrawal_queue_event_local,
    cityHash64(event_name, request_id_from)
);

CREATE TABLE fct_lido_oracle_report_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `report_date_time` DateTime COMMENT 'Reference time of the accounting oracle report' CODEC(DoubleDelta, ZSTD(1)),
    `time_elapsed_seconds` UInt64 COMMENT 'Seconds since the previous report' CODEC(ZSTD(1)),
    `pre_total_pooled_ether_wei` UInt256 COMMENT 'ETH backing stETH before the report, in wei' CODEC(ZSTD(1)),
    `pre_total_shares` UInt256 COMMENT 'stETH shares before the report' CODEC(ZSTD(1)),
    `post_total_pooled_ether_wei` UInt256 COMMENT 'ETH backing stETH after the report, in wei' CODEC(ZSTD(1)),
    `post_total_shares` UInt256 COMMENT 'stETH shares after the report' CODEC(ZSTD(1)),
    `shares_minted_as_fees` UInt256 COMMENT 'Shares minted to the treasury and node operators as fees' CODEC(ZSTD(1)),
    `pre_cl_balance_wei` UInt256 COMMENT 'Principal consensus layer balance: the balance and pending balance at the previous report plus deposits since, in wei' CODEC(ZSTD(1)),
    `post_cl_balance_wei` UInt256 COMMENT 'Consensus layer balance and pending balance of Lido validators at this report, in wei' CODEC(ZSTD(1)),
    `withdrawals_withdrawn_wei` UInt256 COMMENT 'ETH moved from the withdrawal vault, in wei' CODEC(ZSTD(1)),
    `el_rewards_withdrawn_wei` UInt256 COMMENT 'Execution layer rewards moved from the rewards vault, in wei' CODEC(ZSTD(1)),
    `post_buffered_ether_wei` UInt256 COMMENT 'ETH buffered in the Lido contract after the report, in wei' CODEC(ZSTD(1)),
    `share_rate` Float64 COMMENT 'ETH per stETH share after the report' CODEC(ZSTD(1)),
    `apr` Float64 COMMENT 'Annualised growth of the share rate over the report period, the APR stETH holders earned net of fees. 0.03 is 3%' CODEC(ZSTD(1)),
    `event_block_number` UInt64 COMMENT 'Execution block number of the report' CODEC(DoubleDelta, ZSTD(1)),
    `event_date_time` DateTime COMMENT 'Wall clock time of the block of the report' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_hash` FixedString(66) COMMENT 'Execution transaction hash of the report' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Log index of the TokenRebased event within the block' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(report_date_time)
ORDER BY (report_date_time)
COMMENT 'Lido accounting oracle reports: stETH supply and backing before and after each rebase, rewards moved, the share rate and APR. From the TokenRebased and ETHDistributed events of the Lido contract, emitted since the Lido V2 upgrade in May 2023';

CREATE TABLE fct_lido_oracle_report ON CLUSTER '{cluster}' AS fct_lido_oracle_report_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_lido_oracle_report_local,
    cityHash64(report_date_time)
);

CREATE TABLE fct_lido_validator_exit_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `validator_index` UInt32 COMMENT 'The beacon chain validator index' CODEC(ZSTD(1)),
    `pubkey` String COMMENT 'Validator public key, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `staking_module_id` Nullable(UInt32) COMMENT 'Lido staking module from the first exit request. NULL without a request' CODEC(ZSTD(1)),
    `node_operator_id` Nullable(UInt64) COMMENT 'Node operator ID within the module, from the first exit request. NULL without a request' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'One of exited_after_request, exited_before_request (the exit started before Lido first requested it), consolidated_within_lido (consolidated into another Lido validator, so the stake stayed in Lido), triggered_by_module (an execution layer exit Lido never requested, such as one a module''s ejector triggered), exited_without_request (any other exit or slashing Lido never requested) or requested_not_exited',
    `request_count` UInt32 COMMENT 'Exit requests Lido made for the validator' CODEC(ZSTD(1)),
    `first_request_date_time` Nullable(DateTime) COMMENT 'Wall clock time of the block of the first exit request. NULL without a request' CODEC(ZSTD(1)),
    `first_request_block_number` Nullable(UInt64) COMMENT 'Execution block number of the first exit request. NULL without a request' CODEC(ZSTD(1)),
    `first_request_transaction_hash` Nullable(FixedString(66)) COMMENT 'Transaction hash of the first exit request. NULL without a request' CODEC(ZSTD(1)),
    `exit_type` LowCardinality(Nullable(String)) COMMENT 'How the exit started: voluntary_exit, exit_request (execution layer triggered), consolidation_source or slashed. NULL while not exited' CODEC(ZSTD(1)),
    `exit_slot` Nullable(UInt32) COMMENT 'Slot of the block that started the exit. NULL while not exited' CODEC(ZSTD(1)),
    `exit_slot_start_date_time` Nullable(DateTime) COMMENT 'Wall clock time of the slot that started the exit. NULL while not exited' CODEC(ZSTD(1)),
    `request_to_exit_seconds` Nullable(Int64) COMMENT 'Seconds from the first exit request to the slot that started the exit. NULL unless exited_after_request' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY tuple()
ORDER BY (validator_index)
COMMENT 'Lido validator exits compared with the exits Lido requested: one row per validator with Lido withdrawal credentials that was requested to exit or started exiting, with the first request, the first operation that started the exit and the time between them';

CREATE TABLE fct_lido_validator_exit ON CLUSTER '{cluster}' AS fct_lido_validator_exit_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_lido_validator_exit_local,
    cityHash64(validator_index)
);


CREATE TABLE fct_lido_exit_request_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'Start of the day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `staking_module_id` UInt32 COMMENT 'Lido staking module from the exit requests' CODEC(ZSTD(1)),
    `node_operator_id` UInt64 COMMENT 'Node operator ID within the module' CODEC(ZSTD(1)),
    `exit_requests` UInt32 COMMENT 'Exit requests Lido made on the day' CODEC(ZSTD(1)),
    `exits` UInt32 COMMENT 'Requested validators whose exit started on the day' CODEC(ZSTD(1)),
    `open_requests` UInt32 COMMENT 'Requested validators whose exit had not started by the end of the day' CODEC(ZSTD(1)),
    `request_to_exit_seconds_p50` Nullable(Int64) COMMENT 'Median seconds from the first request to the exit, for exits on the day that followed their request. NULL without one' CODEC(ZSTD(1)),
    `request_to_exit_seconds_max` Nullable(Int64) COMMENT 'Longest seconds from the first request to the exit, for exits on the day that followed their request. NULL without one' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, staking_module_id, node_operator_id)
COMMENT 'Lido exit requests per day, staking module and node operator: requests made, requested validators that started exiting, those still waiting at the end of the day, and how long exits took after the request. Exits Lido never requested have no module and are only in fct_lido_validator_exit';

CREATE TABLE fct_lido_exit_request_daily ON CLUSTER '{cluster}' AS fct_lido_exit_request_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_lido_exit_request_daily_local,
    cityHash64(day_start_date, staking_module_id, node_operator_id)
);

CREATE TABLE fct_lido_validator_exit_order_by_exit_time_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `exit_slot_start_date_time` DateTime COMMENT 'Wall clock time of the slot that started the exit' CODEC(DoubleDelta, ZSTD(1)),
    `staking_module_id` UInt32 COMMENT 'Lido staking module from the first exit request' CODEC(ZSTD(1)),
    `node_operator_id` UInt64 COMMENT 'Node operator ID within the module, from the first exit request' CODEC(ZSTD(1)),
    `validator_index` UInt32 COMMENT 'The beacon chain validator index' CODEC(ZSTD(1)),
    `status` LowCardinality(String) COMMENT 'exited_after_request, exited_before_request or consolidated_within_lido, as in fct_lido_validator_exit',
    `first_request_date_time` DateTime COMMENT 'Wall clock time of the block of the first exit request' CODEC(ZSTD(1)),
    `exit_type` LowCardinality(String) COMMENT 'How the exit started: voluntary_exit, exit_request (execution layer triggered), consolidation_source or slashed',
    `request_to_exit_seconds` Nullable(Int64) COMMENT 'Seconds from the first exit request to the slot that started the exit. NULL unless exited_after_request' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(exit_slot_start_date_time)
ORDER BY (exit_slot_start_date_time, staking_module_id, node_operator_id, validator_index)
COMMENT 'The Lido validators in fct_lido_validator_exit that Lido requested to exit and whose exit started, keyed by when the exit started, so a time range lists its exits per staking module and node operator';

CREATE TABLE fct_lido_validator_exit_order_by_exit_time ON CLUSTER '{cluster}' AS fct_lido_validator_exit_order_by_exit_time_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_lido_validator_exit_order_by_exit_time_local,
    cityHash64(validator_index)
);
