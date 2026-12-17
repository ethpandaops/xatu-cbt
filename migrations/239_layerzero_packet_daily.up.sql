CREATE TABLE fct_layerzero_packet_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the events' CODEC(DoubleDelta, ZSTD(1)),
    `src_eid` UInt32 COMMENT 'LayerZero endpoint ID of the source chain' CODEC(ZSTD(1)),
    `verified_count` UInt32 COMMENT 'Packets an account verified during the day with the payload the endpoint committed for them' CODEC(ZSTD(1)),
    `committed_count` UInt32 COMMENT 'Packets the endpoint committed during the day' CODEC(ZSTD(1)),
    `delivered_count` UInt32 COMMENT 'Packets the endpoint marked delivered during the day, by executing or clearing them' CODEC(ZSTD(1)),
    `failed_attempt_count` UInt32 COMMENT 'Reverted lzReceive calls with the committed payload during the day. Anyone can cause one with too little gas, so it is a hint' CODEC(ZSTD(1)),
    `lz_receive_alert_count` UInt32 COMMENT 'LzReceiveAlert events with the committed payload during the day' CODEC(ZSTD(1)),
    `p50_verification_to_delivery_seconds` Nullable(UInt32) COMMENT 'Median seconds from the first verification of the committed payload to delivery, over packets delivered during the day' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, src_eid)
COMMENT 'LayerZero packets arriving on Ethereum per day and source chain: verified, committed, delivered, failed attempts, alerts and delivery latency';

CREATE TABLE fct_layerzero_packet_daily ON CLUSTER '{cluster}' AS fct_layerzero_packet_daily_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_layerzero_packet_daily_local,
    cityHash64(day_start_date, src_eid)
);
