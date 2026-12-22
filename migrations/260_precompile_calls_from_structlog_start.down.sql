-- Restore the comments set in 211_address_call, 226_verifier_precompile_call and 242_bridge_daily_rollups.

-- Comments live on both the _local and the Distributed table, so both are updated.

ALTER TABLE int_block_precompile_call_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Calls to precompiles per block, precompile, execution context and calling code, including calls made inside a transaction. On mainnet from block 23,272,871 only: earlier blocks are missing, not zero';

ALTER TABLE int_block_precompile_call ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Calls to precompiles per block, precompile, execution context and calling code, including calls made inside a transaction. On mainnet from block 23,272,871 only: earlier blocks are missing, not zero';

ALTER TABLE int_verifier_precompile_call_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Calls into verifiers, contracts that call BN254 (0x06-0x08), KZG point evaluation (0x0a) or EIP-2537 (0x0b-0x11) precompiles, one row per call with every precompile it used, its caller and the call path above it. A verifier called several times in a transaction has several rows. On mainnet from block 23,272,871 only: earlier blocks are missing, not zero';

ALTER TABLE int_verifier_precompile_call ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Calls into verifiers, contracts that call BN254 (0x06-0x08), KZG point evaluation (0x0a) or EIP-2537 (0x0b-0x11) precompiles, one row per call with every precompile it used, its caller and the call path above it. A verifier called several times in a transaction has several rows. On mainnet from block 23,272,871 only: earlier blocks are missing, not zero';

ALTER TABLE fct_verifier_call_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Calls into verifiers per day, with the bridge they serve and the precompiles they used. On mainnet from block 23,272,871, where int_verifier_precompile_call starts';

ALTER TABLE fct_verifier_call_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Calls into verifiers per day, with the bridge they serve and the precompiles they used. On mainnet from block 23,272,871, where int_verifier_precompile_call starts';
