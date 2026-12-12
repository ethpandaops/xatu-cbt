-- Sepolia's blob-fee rows from before the cannon re-derive have NULL max_fee_per_blob_gas and fee_cap_headroom,
-- because canonical_execution_transaction lacked the fee cap when they ran. CBT keeps one merged position row per
-- model, so reset all three and let them rebuild from their first block over the re-derived rows. The `database`
-- filter makes this a no-op on every other network.
ALTER TABLE admin_cbt_incremental_local ON CLUSTER '{cluster}'
DELETE WHERE `database` = 'sepolia' AND `table` IN (
    'int_transaction_blob_fee',
    'fct_blob_fee_daily',
    'fct_blob_fee_by_submitter_daily'
) SETTINGS mutations_sync = 2;
