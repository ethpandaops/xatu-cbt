ALTER TABLE fct_execution_request_outcome_local ON CLUSTER '{cluster}'
    MODIFY SETTING deduplicate_merge_projection_mode = 'rebuild';

ALTER TABLE fct_execution_request_outcome_local ON CLUSTER '{cluster}'
ADD PROJECTION IF NOT EXISTS p_by_validator_index
(
    SELECT *
    ORDER BY (validator_index, slot_start_date_time, request_type, position_in_block)
);

ALTER TABLE fct_execution_request_outcome_local ON CLUSTER '{cluster}'
    MATERIALIZE PROJECTION p_by_validator_index;

CREATE TABLE fct_execution_request_rejection_by_source_daily_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `day_start_date` Date COMMENT 'The day (UTC) of the first snapshot after the block that included the requests' CODEC(DoubleDelta, ZSTD(1)),
    `source_address` String COMMENT 'Address that called the EIP-7002 or EIP-7251 system contract, lowercase' CODEC(ZSTD(1)),
    `request_type` LowCardinality(String) COMMENT 'exit_request, withdrawal_request, switch_to_compounding or consolidation',
    `rejection_reason` LowCardinality(String) COMMENT 'Why the chain ignored the requests, as in fct_execution_request_outcome',
    `request_count` UInt32 COMMENT 'Rejected requests' CODEC(ZSTD(1)),
    `validator_count` UInt32 COMMENT 'Distinct pubkeys the rejected requests named (consolidation sources)' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfYear(day_start_date)
ORDER BY (day_start_date, source_address, request_type, rejection_reason)
COMMENT 'Daily rejected withdrawal and consolidation requests per source address, request type and rejection reason';

CREATE TABLE fct_execution_request_rejection_by_source_daily ON CLUSTER '{cluster}'
AS fct_execution_request_rejection_by_source_daily_local
ENGINE = Distributed('{cluster}', currentDatabase(), fct_execution_request_rejection_by_source_daily_local, cityHash64(day_start_date, source_address));
