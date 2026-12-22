-- A Gloas block can land without its execution payload, and 0 reads as the genesis block.
ALTER TABLE fct_block_head_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number Nullable(UInt32) COMMENT 'The block number of the execution payload, NULL for a block without one';

ALTER TABLE fct_block_head ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number Nullable(UInt32) COMMENT 'The block number of the execution payload, NULL for a block without one';
