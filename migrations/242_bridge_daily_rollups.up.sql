ALTER TABLE fct_op_withdrawal_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `needs_reproof` Bool COMMENT 'Not finalized, and its latest proof can no longer finalize it: the chain stopped using its factory or L2OutputOracle, or its game was retired, blacklisted or not of the respected type' CODEC(ZSTD(1)),
    ADD COLUMN IF NOT EXISTS `open_past_window` Bool COMMENT 'Not finalized and not needs_reproof, though it could have been: its latest proof is older than the proof maturity delay then in force and its game resolved for the defender more than the finality delay ago' CODEC(ZSTD(1));

ALTER TABLE fct_op_withdrawal ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `needs_reproof` Bool COMMENT 'Not finalized, and its latest proof can no longer finalize it: the chain stopped using its factory or L2OutputOracle, or its game was retired, blacklisted or not of the respected type',
    ADD COLUMN IF NOT EXISTS `open_past_window` Bool COMMENT 'Not finalized and not needs_reproof, though it could have been: its latest proof is older than the proof maturity delay then in force and its game resolved for the defender more than the finality delay ago';

CREATE TABLE fct_bridge_withdrawal_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the withdrawals leave, such as op_mainnet, base, arbitrum_one or lighter' CODEC(ZSTD(1)),
    `proven_count` Nullable(UInt32) COMMENT 'Withdrawals first proven on the day. Null for chains without a proof step on L1' CODEC(ZSTD(1)),
    `finalized_count` UInt32 COMMENT 'Withdrawals finalized on the day, or executed for Arbitrum chains and paid out for Lighter' CODEC(ZSTD(1)),
    `finalized_value` UInt256 COMMENT 'ETH in wei those withdrawals sent. For OP Stack chains the decoded value of withdrawals whose call succeeded, which is missing for withdrawals proven before the data starts' CODEC(ZSTD(1)),
    `open_count` Nullable(UInt32) COMMENT 'Withdrawals proven and not finalized at the end of the day' CODEC(ZSTD(1)),
    `open_past_window_count` Nullable(UInt32) COMMENT 'Open withdrawals at the end of the day that could have been finalized: latest proof older than the proof maturity delay in force then and its game resolved for the defender more than the finality delay before. Disjoint from reproving_count' CODEC(ZSTD(1)),
    `reproving_count` Nullable(UInt32) COMMENT 'Open withdrawals at the end of the day whose latest proof could no longer finalize them: its factory or L2OutputOracle retired or never listed, or its game retired, blacklisted or not of the respected type' CODEC(ZSTD(1)),
    `not_sent_count` Nullable(UInt32) COMMENT 'Withdrawals first proven on the day that two L2 endpoints agree were never sent. OP Mainnet only' CODEC(ZSTD(1)),
    `hash_mismatch_count` Nullable(UInt32) COMMENT 'Withdrawals first proven on the day whose decoded withdrawal does not re-hash to its hash' CODEC(ZSTD(1)),
    `p50_proof_to_finalization_seconds` Nullable(UInt32) COMMENT 'Median seconds from the proof a finalization used to the finalization, over the day''s finalizations' CODEC(ZSTD(1)),
    `p90_proof_to_finalization_seconds` Nullable(UInt32) COMMENT '90th percentile of the same, over the day''s finalizations' CODEC(ZSTD(1)),
    `p50_proof_to_finalization_seconds_30d` Nullable(UInt32) COMMENT 'Median of the same over the finalizations in the 30 days ending on the day' CODEC(ZSTD(1)),
    `p90_proof_to_finalization_seconds_30d` Nullable(UInt32) COMMENT '90th percentile of the same over the finalizations in the 30 days ending on the day' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, chain)
COMMENT 'Withdrawals per day and chain across the OP Stack, Arbitrum and Lighter bridges: proofs, finalizations, open withdrawals at the end of the day and time to finalize';

CREATE TABLE fct_bridge_withdrawal_daily ON CLUSTER '{cluster}' AS fct_bridge_withdrawal_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_bridge_withdrawal_daily_local,
    cityHash64(day_start_date, chain)
);

CREATE TABLE fct_bridge_proof_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `chain` LowCardinality(String) COMMENT 'Chain the claims are about, such as op_mainnet, base, arbitrum_one or lighter. Games of a shared factory sit under its first chain' CODEC(ZSTD(1)),
    `kind` LowCardinality(String) COMMENT 'dispute_game (OP Stack), assertion (Arbitrum) or lighter_batch' CODEC(ZSTD(1)),
    `shared_with` Array(LowCardinality(String)) COMMENT 'Other chains the claims also secure, such as unichain for the shared OP Mainnet factory' CODEC(ZSTD(1)),
    `created_count` UInt32 COMMENT 'Games created, assertions made or batches committed on the day' CODEC(ZSTD(1)),
    `contested_count` UInt32 COMMENT 'Of those, games with at least one move or assertions with a rival sibling, as of the latest run. Always 0 for Lighter batches' CODEC(ZSTD(1)),
    `open_count` UInt32 COMMENT 'Claims created by the end of the day and not resolved then' CODEC(ZSTD(1)),
    `resolved_for_count` UInt32 COMMENT 'Claims resolved for the proposer on the day: defender_wins, confirmed, or batches verified' CODEC(ZSTD(1)),
    `resolved_against_count` UInt32 COMMENT 'Claims resolved against the proposer on the day: challenger_wins, rejected, or batches reverted before verification' CODEC(ZSTD(1)),
    `p50_gap_seconds` Nullable(UInt32) COMMENT 'Median seconds between consecutive creations, for the creations on the day, each measured from the previous creation even on an earlier day' CODEC(ZSTD(1)),
    `max_gap_seconds` Nullable(UInt32) COMMENT 'Longest of those gaps' CODEC(ZSTD(1)),
    `latest_created_date_time` Nullable(DateTime) COMMENT 'Time of the last creation on the day' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, chain, kind)
COMMENT 'State claims per day, chain and kind: OP Stack dispute games, Arbitrum assertions and Lighter batches, with how many were contested, resolved each way and still open';

CREATE TABLE fct_bridge_proof_daily ON CLUSTER '{cluster}' AS fct_bridge_proof_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_bridge_proof_daily_local,
    cityHash64(day_start_date, chain, kind)
);

CREATE TABLE fct_verifier_call_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC)' CODEC(DoubleDelta, ZSTD(1)),
    `verifier_address` String COMMENT 'Verifier called, as in int_verifier_precompile_call, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `chain` String COMMENT 'Chain of the first dim_bridge_contract contract on the call path, the verifier first and then its callers nearest first, or empty when none is listed' CODEC(ZSTD(1)),
    `label` String COMMENT 'Label of that contract in dim_bridge_contract, or empty. A verifier reached through two listed contracts of one chain gets a row for each' CODEC(ZSTD(1)),
    `call_count` UInt64 COMMENT 'Calls into the verifier on the day' CODEC(ZSTD(1)),
    `gas` UInt64 COMMENT 'Gas those calls used, everything they called included' CODEC(ZSTD(1)),
    `precompile_addresses` Array(String) COMMENT 'Precompiles the verifier called on the day, sorted' CODEC(ZSTD(1)),
    `precompile_call_counts` Array(UInt64) COMMENT 'Calls to each precompile in precompile_addresses' CODEC(ZSTD(1)),
    `precompile_gas` Array(UInt64) COMMENT 'Gas used by each precompile in precompile_addresses' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, verifier_address, chain, label)
COMMENT 'Calls into verifiers per day, with the bridge they serve and the precompiles they used. On mainnet from block 23,272,871, where int_verifier_precompile_call starts';

CREATE TABLE fct_verifier_call_daily ON CLUSTER '{cluster}' AS fct_verifier_call_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_verifier_call_daily_local,
    cityHash64(day_start_date, verifier_address, chain, label)
);
