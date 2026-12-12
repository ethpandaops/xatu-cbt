CREATE TABLE int_chainlink_answer_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `aggregator` String COMMENT 'Aggregator that published the answer, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block of the AnswerUpdated event' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of its transaction in the block' CODEC(ZSTD(1)),
    `log_index` UInt32 COMMENT 'Position of the event in the block' CODEC(ZSTD(1)),
    `round_id` UInt64 COMMENT 'Aggregator round of the answer' CODEC(ZSTD(1)),
    `answer` Int256 COMMENT 'Answer as published, scaled by the feed decimals' CODEC(ZSTD(1)),
    `updated_at` DateTime COMMENT 'Time the aggregator reports for the answer' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 5000000)
ORDER BY (aggregator, block_number, log_index)
COMMENT 'Every answer a Chainlink aggregator published, from its AnswerUpdated events';

CREATE TABLE int_chainlink_answer ON CLUSTER '{cluster}' AS int_chainlink_answer_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_chainlink_answer_local,
    cityHash64(aggregator)
);

CREATE TABLE int_chainlink_feed_aggregator_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `proxy` String COMMENT 'Proxy address of the feed, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `block_number` UInt32 COMMENT 'Block in which the aggregator took over' CODEC(DoubleDelta, ZSTD(1)),
    `transaction_index` UInt32 COMMENT 'Position of that transaction in the block' CODEC(ZSTD(1)),
    `internal_index` UInt32 COMMENT 'Position of the storage write within the transaction' CODEC(ZSTD(1)),
    `aggregator` String COMMENT 'Aggregator behind the proxy from this block, lowercase 0x-prefixed' CODEC(ZSTD(1)),
    `phase_id` UInt16 COMMENT 'Phase the proxy numbers this aggregator by' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) ORDER BY (proxy, block_number, transaction_index, internal_index)
COMMENT 'The aggregator behind each configured Chainlink feed proxy, and the block it took over';

CREATE TABLE int_chainlink_feed_aggregator ON CLUSTER '{cluster}' AS int_chainlink_feed_aggregator_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    int_chainlink_feed_aggregator_local,
    cityHash64(proxy)
);

CREATE TABLE fct_chainlink_price_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the blocks the answers were published in' CODEC(DoubleDelta, ZSTD(1)),
    `feed` String COMMENT 'Feed name, such as ETH/USD' CODEC(ZSTD(1)),
    `open` Float64 COMMENT 'First answer of the day' CODEC(ZSTD(1)),
    `high` Float64 COMMENT 'Highest answer of the day' CODEC(ZSTD(1)),
    `low` Float64 COMMENT 'Lowest answer of the day' CODEC(ZSTD(1)),
    `close` Float64 COMMENT 'Last answer of the day' CODEC(ZSTD(1)),
    `update_count` UInt32 COMMENT 'Answers published during the day' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (feed, day_start_date)
COMMENT 'Daily open, high, low and close of each configured Chainlink price feed';

CREATE TABLE fct_chainlink_price_daily ON CLUSTER '{cluster}' AS fct_chainlink_price_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_chainlink_price_daily_local,
    cityHash64(feed, day_start_date)
);
