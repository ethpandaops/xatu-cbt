-- ClickHouse only drops Nullable with a default to replace the NULLs.
ALTER TABLE fct_block_head_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number UInt32 DEFAULT 0 COMMENT 'The block number of the execution payload';

ALTER TABLE fct_block_head_local ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number REMOVE DEFAULT;

ALTER TABLE fct_block_head ON CLUSTER '{cluster}'
MODIFY COLUMN execution_payload_block_number UInt32 COMMENT 'The block number of the execution payload';
