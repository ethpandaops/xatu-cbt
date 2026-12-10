-- What each call into a precompile did, from the columns xatu migration 044 adds to
-- canonical_execution_transaction_structlog_agg: int_transaction_call_frame carries them on the
-- frame a call into a precompile opens, and int_block_precompile_call adds them up per row.
--
-- Columns live on both the _local and the Distributed table, so both are updated.

ALTER TABLE int_transaction_call_frame_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `precompile_success` Nullable(Bool) COMMENT 'Whether the call into the precompile succeeded: false when the precompile failed (malformed input, out of gas) or the call failed before it ran. ecrecover (0x01) and P256VERIFY (0x100) report an invalid signature as success with empty output. Set on frames entered by a call into a precompile, NULL elsewhere and for frames whose trace did not report it (processed before structlog_agg recorded it)' CODEC(ZSTD(1)),
    ADD COLUMN IF NOT EXISTS `precompile_input_size` Nullable(UInt32) COMMENT 'Length of the input of the call into the precompile, in bytes. Set on frames entered by a call into a precompile, NULL elsewhere and for frames whose trace did not report it (processed before structlog_agg recorded it)' CODEC(ZSTD(1)),
    ADD COLUMN IF NOT EXISTS `precompile_input` Nullable(String) COMMENT 'Input of a call into modexp (0x05) as 0x-prefixed hex, at most its first 3168 bytes. NULL for other precompiles and for frames whose input structlog_agg did not record (processed before it did, or traced over RPC)' CODEC(ZSTD(1));

ALTER TABLE int_transaction_call_frame ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `precompile_success` Nullable(Bool) COMMENT 'Whether the call into the precompile succeeded: false when the precompile failed (malformed input, out of gas) or the call failed before it ran. ecrecover (0x01) and P256VERIFY (0x100) report an invalid signature as success with empty output. Set on frames entered by a call into a precompile, NULL elsewhere and for frames whose trace did not report it (processed before structlog_agg recorded it)',
    ADD COLUMN IF NOT EXISTS `precompile_input_size` Nullable(UInt32) COMMENT 'Length of the input of the call into the precompile, in bytes. Set on frames entered by a call into a precompile, NULL elsewhere and for frames whose trace did not report it (processed before structlog_agg recorded it)',
    ADD COLUMN IF NOT EXISTS `precompile_input` Nullable(String) COMMENT 'Input of a call into modexp (0x05) as 0x-prefixed hex, at most its first 3168 bytes. NULL for other precompiles and for frames whose input structlog_agg did not record (processed before it did, or traced over RPC)';

ALTER TABLE int_block_precompile_call_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `failed_call_count` Nullable(UInt32) COMMENT 'Number of those calls that failed: the precompile failed (invalid input, out of gas) or the call failed before it ran. NULL when any of them was processed before structlog_agg recorded the outcome' CODEC(ZSTD(1)),
    ADD COLUMN IF NOT EXISTS `input_bytes` Nullable(UInt64) COMMENT 'Total input of those calls, in bytes. NULL when any of them was processed before structlog_agg recorded the input size' CODEC(ZSTD(1)),
    ADD COLUMN IF NOT EXISTS `modexp_moduli` Array(String) COMMENT 'Distinct moduli of those calls into modexp (0x05), failed calls included, 0x-prefixed hex as modexp reads them (zero-padded when the input is short), sorted. Empty for other precompiles. Calls whose input structlog_agg did not record (processed before it did, or traced over RPC), calls with an empty modulus and calls with a base, exponent or modulus length above 1024 bytes add none' CODEC(ZSTD(1));

ALTER TABLE int_block_precompile_call ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `failed_call_count` Nullable(UInt32) COMMENT 'Number of those calls that failed: the precompile failed (invalid input, out of gas) or the call failed before it ran. NULL when any of them was processed before structlog_agg recorded the outcome',
    ADD COLUMN IF NOT EXISTS `input_bytes` Nullable(UInt64) COMMENT 'Total input of those calls, in bytes. NULL when any of them was processed before structlog_agg recorded the input size',
    ADD COLUMN IF NOT EXISTS `modexp_moduli` Array(String) COMMENT 'Distinct moduli of those calls into modexp (0x05), failed calls included, 0x-prefixed hex as modexp reads them (zero-padded when the input is short), sorted. Empty for other precompiles. Calls whose input structlog_agg did not record (processed before it did, or traced over RPC), calls with an empty modulus and calls with a base, exponent or modulus length above 1024 bytes add none';
