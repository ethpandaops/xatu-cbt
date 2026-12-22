-- A Gloas block can land without its execution payload, and 0 reads as the genesis block or an empty payload.
ALTER TABLE int_block_canonical_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number Nullable(UInt32) COMMENT 'The block number of the execution payload, NULL for a block without one';

ALTER TABLE int_block_canonical ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number Nullable(UInt32) COMMENT 'The block number of the execution payload, NULL for a block without one';

ALTER TABLE fct_block_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number Nullable(UInt32) COMMENT 'The block number of the execution payload, NULL for a block without one';

ALTER TABLE fct_block ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number Nullable(UInt32) COMMENT 'The block number of the execution payload, NULL for a block without one';

ALTER TABLE int_block_mev_canonical_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number Nullable(UInt64) COMMENT 'The block number of the proposer payload, NULL for a block without one',
MODIFY COLUMN gas_used Nullable(UInt64) COMMENT 'The gas used of the proposer payload, NULL for a block without one',
MODIFY COLUMN transaction_count Nullable(UInt32) COMMENT 'The number of transactions in the proposer payload, NULL for a block without one';

ALTER TABLE int_block_mev_canonical ON CLUSTER '{cluster}'
MODIFY COLUMN block_number Nullable(UInt64) COMMENT 'The block number of the proposer payload, NULL for a block without one',
MODIFY COLUMN gas_used Nullable(UInt64) COMMENT 'The gas used of the proposer payload, NULL for a block without one',
MODIFY COLUMN transaction_count Nullable(UInt32) COMMENT 'The number of transactions in the proposer payload, NULL for a block without one';

ALTER TABLE fct_block_mev_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number Nullable(UInt64) COMMENT 'The block number of the proposer payload, NULL for a block without one',
MODIFY COLUMN gas_used Nullable(UInt64) COMMENT 'The gas used of the proposer payload, NULL for a block without one',
MODIFY COLUMN transaction_count Nullable(UInt32) COMMENT 'The number of transactions in the proposer payload, NULL for a block without one';

ALTER TABLE fct_block_mev ON CLUSTER '{cluster}'
MODIFY COLUMN block_number Nullable(UInt64) COMMENT 'The block number of the proposer payload, NULL for a block without one',
MODIFY COLUMN gas_used Nullable(UInt64) COMMENT 'The gas used of the proposer payload, NULL for a block without one',
MODIFY COLUMN transaction_count Nullable(UInt32) COMMENT 'The number of transactions in the proposer payload, NULL for a block without one';

ALTER TABLE fct_block_mev_head_local ON CLUSTER '{cluster}'
MODIFY COLUMN block_number Nullable(UInt64) COMMENT 'The block number of the proposer payload, NULL for a block without one',
MODIFY COLUMN gas_used Nullable(UInt64) COMMENT 'The gas used of the proposer payload, NULL for a block without one',
MODIFY COLUMN transaction_count Nullable(UInt32) COMMENT 'The number of transactions in the proposer payload, NULL for a block without one';

ALTER TABLE fct_block_mev_head ON CLUSTER '{cluster}'
MODIFY COLUMN block_number Nullable(UInt64) COMMENT 'The block number of the proposer payload, NULL for a block without one',
MODIFY COLUMN gas_used Nullable(UInt64) COMMENT 'The gas used of the proposer payload, NULL for a block without one',
MODIFY COLUMN transaction_count Nullable(UInt32) COMMENT 'The number of transactions in the proposer payload, NULL for a block without one';
