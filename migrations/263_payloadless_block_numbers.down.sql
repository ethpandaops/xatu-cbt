-- ClickHouse only drops Nullable with a default to replace the NULLs.
ALTER TABLE int_block_canonical_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number UInt32 DEFAULT 0 COMMENT 'The block number of the execution payload';

ALTER TABLE int_block_canonical_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number REMOVE DEFAULT;

ALTER TABLE int_block_canonical ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number UInt32 COMMENT 'The block number of the execution payload';

ALTER TABLE fct_block_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number UInt32 DEFAULT 0 COMMENT 'The block number of the execution payload';

ALTER TABLE fct_block_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number REMOVE DEFAULT;

ALTER TABLE fct_block ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number UInt32 COMMENT 'The block number of the execution payload';

ALTER TABLE int_block_mev_canonical_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number UInt64 DEFAULT 0 COMMENT 'The block number of the proposer payload',
MODIFY COLUMN gas_used UInt64 DEFAULT 0 COMMENT 'The gas used of the proposer payload',
MODIFY COLUMN transaction_count UInt32 DEFAULT 0 COMMENT 'The number of transactions in the proposer payload';

ALTER TABLE int_block_mev_canonical_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number REMOVE DEFAULT,
MODIFY COLUMN gas_used REMOVE DEFAULT,
MODIFY COLUMN transaction_count REMOVE DEFAULT;

ALTER TABLE int_block_mev_canonical ON CLUSTER '{cluster}'
MODIFY COLUMN block_number UInt64 COMMENT 'The block number of the proposer payload',
MODIFY COLUMN gas_used UInt64 COMMENT 'The gas used of the proposer payload',
MODIFY COLUMN transaction_count UInt32 COMMENT 'The number of transactions in the proposer payload';

ALTER TABLE fct_block_mev_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number UInt64 DEFAULT 0 COMMENT 'The block number of the proposer payload',
MODIFY COLUMN gas_used UInt64 DEFAULT 0 COMMENT 'The gas used of the proposer payload',
MODIFY COLUMN transaction_count UInt32 DEFAULT 0 COMMENT 'The number of transactions in the proposer payload';

ALTER TABLE fct_block_mev_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number REMOVE DEFAULT,
MODIFY COLUMN gas_used REMOVE DEFAULT,
MODIFY COLUMN transaction_count REMOVE DEFAULT;

ALTER TABLE fct_block_mev ON CLUSTER '{cluster}'
MODIFY COLUMN block_number UInt64 COMMENT 'The block number of the proposer payload',
MODIFY COLUMN gas_used UInt64 COMMENT 'The gas used of the proposer payload',
MODIFY COLUMN transaction_count UInt32 COMMENT 'The number of transactions in the proposer payload';

ALTER TABLE fct_block_mev_head_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number UInt64 DEFAULT 0 COMMENT 'The block number of the proposer payload',
MODIFY COLUMN gas_used UInt64 DEFAULT 0 COMMENT 'The gas used of the proposer payload',
MODIFY COLUMN transaction_count UInt32 DEFAULT 0 COMMENT 'The number of transactions in the proposer payload';

ALTER TABLE fct_block_mev_head_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number REMOVE DEFAULT,
MODIFY COLUMN gas_used REMOVE DEFAULT,
MODIFY COLUMN transaction_count REMOVE DEFAULT;

ALTER TABLE fct_block_mev_head ON CLUSTER '{cluster}'
MODIFY COLUMN block_number UInt64 COMMENT 'The block number of the proposer payload',
MODIFY COLUMN gas_used UInt64 COMMENT 'The gas used of the proposer payload',
MODIFY COLUMN transaction_count UInt32 COMMENT 'The number of transactions in the proposer payload';
