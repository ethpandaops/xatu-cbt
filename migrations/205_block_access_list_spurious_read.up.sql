CREATE TABLE int_block_access_list_spurious_read_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `block_number` UInt64 COMMENT 'The block number' CODEC(DoubleDelta, ZSTD(1)),
    `bal_storage_read_count` UInt32 COMMENT 'Storage reads the block access list declares' CODEC(ZSTD(1)),
    `traced_read_count` UInt32 COMMENT 'Declared reads a transaction touched, by the prestate tracer' CODEC(ZSTD(1)),
    `system_contract_read_count` UInt32 COMMENT 'Untraced declared reads of the EIP-2935, EIP-4788, EIP-7002 and EIP-7251 system contracts' CODEC(ZSTD(1)),
    `spurious_read_count` UInt32 COMMENT 'Declared reads no transaction touched, system contracts left out' CODEC(ZSTD(1)),
    `spurious_read_addresses` Array(String) COMMENT 'Up to 20 addresses with spurious reads' CODEC(ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY intDiv(block_number, 201600)
ORDER BY (block_number)
COMMENT 'Per-block EIP-7928 storage reads declared in the block access list against the slots the transactions touched';

CREATE TABLE int_block_access_list_spurious_read ON CLUSTER '{cluster}'
AS int_block_access_list_spurious_read_local
ENGINE = Distributed('{cluster}', currentDatabase(), int_block_access_list_spurious_read_local, cityHash64(block_number));
