-- The Distributed tables don't inherit columns added to the local ones.
ALTER TABLE fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `first_signed` Bool COMMENT 'Whether the address signed for the first time over the day, with a transaction or an EIP-7702 authorization, whatever its balance at the end of it' CODEC(ZSTD(1)) AFTER `eth_tier`,
    MODIFY ORDER BY (day_start_date, from_key_exposure, to_key_exposure, eth_tier, first_signed);

ALTER TABLE fct_address_key_exposure_transition_daily ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `first_signed` Bool COMMENT 'Whether the address signed for the first time over the day, with a transaction or an EIP-7702 authorization, whatever its balance at the end of it' AFTER `eth_tier`;

ALTER TABLE fct_address_key_exposure_settled_transition_daily_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `first_signed` Bool COMMENT 'Whether the address signed for the first time over the day, with a transaction or an EIP-7702 authorization, whatever its balance at the end of it' CODEC(ZSTD(1)) AFTER `eth_tier`,
    MODIFY ORDER BY (day_start_date, from_key_exposure, to_key_exposure, eth_tier, first_signed);

ALTER TABLE fct_address_key_exposure_settled_transition_daily ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `first_signed` Bool COMMENT 'Whether the address signed for the first time over the day, with a transaction or an EIP-7702 authorization, whatever its balance at the end of it' AFTER `eth_tier`;

-- Existing rows read first_signed as false, and a rebuilt day may have no such row to replace them, so both tables
-- start over from their first day.
TRUNCATE TABLE IF EXISTS fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}' SYNC;
TRUNCATE TABLE IF EXISTS fct_address_key_exposure_settled_transition_daily_local ON CLUSTER '{cluster}' SYNC;

ALTER TABLE admin_cbt_incremental_local ON CLUSTER '{cluster}'
DELETE WHERE `table` IN (
    'fct_address_key_exposure_transition_daily',
    'fct_address_key_exposure_settled_transition_daily'
) SETTINGS mutations_sync = 2;
