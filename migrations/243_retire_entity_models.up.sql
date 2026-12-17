-- Drops models nothing reads once lab reads the attribution label tables: the five entity group tables (organisation
-- lido replaces the Lido group), fct_block_graffiti_client_by_entity_weekly,
-- fct_validator_count_by_entity_by_status_daily (lab's entity filters read dim_validator_label instead) and the
-- Rocket Pool node tables. Their CBT models are removed, and their coverage rows go with them.

DROP TABLE IF EXISTS fct_validator_stake_by_entity_group_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_validator_stake_by_entity_group_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_attestation_vote_correctness_by_entity_group_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_attestation_vote_correctness_by_entity_group_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_proposal_by_entity_group_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_block_proposal_by_entity_group_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_by_entity_group_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_block_graffiti_client_by_entity_group_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_version_by_entity_group_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_block_graffiti_client_version_by_entity_group_daily_local ON CLUSTER '{cluster}' SYNC;
DROP TABLE IF EXISTS fct_block_graffiti_client_by_entity_weekly ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_block_graffiti_client_by_entity_weekly_local ON CLUSTER '{cluster}' SYNC;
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
    'fct_validator_stake_by_entity_group_daily',
    'fct_attestation_vote_correctness_by_entity_group_daily',
    'fct_block_proposal_by_entity_group_daily',
    'fct_block_graffiti_client_by_entity_group_daily',
    'fct_block_graffiti_client_version_by_entity_group_daily',
    'fct_block_graffiti_client_by_entity_weekly',
    'fct_validator_count_by_entity_by_status_daily',
    'dim_rocketpool_node',
    'int_rocketpool_node_event',
    'int_rocketpool_node_timezone'
) SETTINGS mutations_sync = 2;

ALTER TABLE admin_cbt_scheduled_local ON CLUSTER '{cluster}'
DELETE WHERE `table` IN (
    'fct_validator_stake_by_entity_group_daily',
    'fct_attestation_vote_correctness_by_entity_group_daily',
    'fct_block_proposal_by_entity_group_daily',
    'fct_block_graffiti_client_by_entity_group_daily',
    'fct_block_graffiti_client_version_by_entity_group_daily',
    'fct_block_graffiti_client_by_entity_weekly',
    'fct_validator_count_by_entity_by_status_daily',
    'dim_rocketpool_node',
    'int_rocketpool_node_event',
    'int_rocketpool_node_timezone'
) SETTINGS mutations_sync = 2;
