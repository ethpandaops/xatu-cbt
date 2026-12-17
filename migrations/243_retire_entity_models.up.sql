-- Drops models nothing reads once lab's entity filters (Clients, Slots and the block table) read dim_validator_label
-- instead of fct_validator_count_by_entity_by_status_daily. Nothing reads fct_slot_summary, fct_block_graffiti_head
-- or the Rocket Pool node tables. Their CBT models are removed, and their coverage rows go with them.

DROP TABLE IF EXISTS fct_slot_summary ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_slot_summary_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_head ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_block_graffiti_head_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_validator_count_by_entity_by_status_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_validator_count_by_entity_by_status_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS dim_rocketpool_node ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS dim_rocketpool_node_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS int_rocketpool_node_event ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_rocketpool_node_event_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS int_rocketpool_node_timezone ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS int_rocketpool_node_timezone_local ON CLUSTER '{cluster}' SYNC;

ALTER TABLE admin_cbt_incremental_local ON CLUSTER '{cluster}'
DELETE WHERE `table` IN (
    'fct_slot_summary',
    'fct_block_graffiti_head',
    'fct_validator_count_by_entity_by_status_daily',
    'dim_rocketpool_node',
    'int_rocketpool_node_event',
    'int_rocketpool_node_timezone'
) SETTINGS mutations_sync = 2;

ALTER TABLE admin_cbt_scheduled_local ON CLUSTER '{cluster}'
DELETE WHERE `table` IN (
    'fct_slot_summary',
    'fct_block_graffiti_head',
    'fct_validator_count_by_entity_by_status_daily',
    'dim_rocketpool_node',
    'int_rocketpool_node_event',
    'int_rocketpool_node_timezone'
) SETTINGS mutations_sync = 2;
