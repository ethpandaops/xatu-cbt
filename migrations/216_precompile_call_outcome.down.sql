ALTER TABLE int_block_precompile_call ON CLUSTER '{cluster}'
    DROP COLUMN IF EXISTS `failed_call_count`,
    DROP COLUMN IF EXISTS `input_bytes`,
    DROP COLUMN IF EXISTS `modexp_moduli`;

ALTER TABLE int_block_precompile_call_local ON CLUSTER '{cluster}'
    DROP COLUMN IF EXISTS `failed_call_count`,
    DROP COLUMN IF EXISTS `input_bytes`,
    DROP COLUMN IF EXISTS `modexp_moduli`;

ALTER TABLE int_transaction_call_frame ON CLUSTER '{cluster}'
    DROP COLUMN IF EXISTS `precompile_success`,
    DROP COLUMN IF EXISTS `precompile_input_size`,
    DROP COLUMN IF EXISTS `precompile_input`;

ALTER TABLE int_transaction_call_frame_local ON CLUSTER '{cluster}'
    DROP COLUMN IF EXISTS `precompile_success`,
    DROP COLUMN IF EXISTS `precompile_input_size`,
    DROP COLUMN IF EXISTS `precompile_input`;
