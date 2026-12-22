-- The gas models follow Glamsterdam's prices, and tell its rows by their state gas (EIP-8037), which no earlier row has.
--
-- Columns live on both the _local and the Distributed table, so both are updated.

ALTER TABLE int_transaction_call_frame_opcode_gas_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `state_gas` Nullable(UInt64) COMMENT 'The state gas (EIP-8037) in gas. NULL before Glamsterdam' CODEC(ZSTD(1)) AFTER `gas_cumulative`;

ALTER TABLE int_transaction_call_frame_local ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `state_gas` Nullable(UInt64) COMMENT 'The state gas (EIP-8037) in gas. From Glamsterdam the root frame also holds what the transaction pays outside its opcodes: its authorizations, the account it creates, loading a delegated recipient''s code, its code deposit, and a precompile it calls directly. NULL before Glamsterdam' CODEC(ZSTD(1)) AFTER `calldata_floor_gas`;

ALTER TABLE int_transaction_call_frame_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `calldata_floor_gas` 'Calldata floor. Before Glamsterdam 21000 + 10 * (zero input bytes + 4 * non-zero input bytes) (EIP-7623). From Glamsterdam 12000 for a transaction to its sender, 15000 to another account, 21000 with value or 24000 for a creation, + 64 * input bytes + 1280 * access list addresses + 2048 * storage keys (EIP-2780, EIP-7976, EIP-7981). The receipt is max(intrinsic_gas + gas_cumulative - min(gas_refund, (intrinsic_gas + gas_cumulative) / 5), calldata_floor_gas). Only populated for root frame (call_frame_id=0) from Prague, NULL before';

ALTER TABLE int_transaction_call_frame_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `intrinsic_gas` 'Intrinsic tx cost from the transaction, at the prices of its block''s fork: base cost + calldata + initcode words + access list + EIP-7702 authorizations. The base is 21000 (53000 for a creation), and from Glamsterdam 12000 to 24000 by what the transaction does (EIP-2780). Excludes refunds and the calldata floor. Only populated for root frame (call_frame_id=0).';

ALTER TABLE fct_transaction_access_list_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `eip2930_gas` 'The warming charge: 2,400 per address plus 1,900 per key (EIP-2930), and from Glamsterdam 2,900 plus 2,000 (EIP-8038)';

ALTER TABLE int_transaction_call_frame_opcode_gas ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `state_gas` Nullable(UInt64) COMMENT 'The state gas (EIP-8037) in gas. NULL before Glamsterdam' AFTER `gas_cumulative`;

ALTER TABLE int_transaction_call_frame ON CLUSTER '{cluster}'
    ADD COLUMN IF NOT EXISTS `state_gas` Nullable(UInt64) COMMENT 'The state gas (EIP-8037) in gas. From Glamsterdam the root frame also holds what the transaction pays outside its opcodes: its authorizations, the account it creates, loading a delegated recipient''s code, its code deposit, and a precompile it calls directly. NULL before Glamsterdam' AFTER `calldata_floor_gas`;

ALTER TABLE int_transaction_call_frame ON CLUSTER '{cluster}'
    COMMENT COLUMN `calldata_floor_gas` 'Calldata floor. Before Glamsterdam 21000 + 10 * (zero input bytes + 4 * non-zero input bytes) (EIP-7623). From Glamsterdam 12000 for a transaction to its sender, 15000 to another account, 21000 with value or 24000 for a creation, + 64 * input bytes + 1280 * access list addresses + 2048 * storage keys (EIP-2780, EIP-7976, EIP-7981). The receipt is max(intrinsic_gas + gas_cumulative - min(gas_refund, (intrinsic_gas + gas_cumulative) / 5), calldata_floor_gas). Only populated for root frame (call_frame_id=0) from Prague, NULL before';

ALTER TABLE int_transaction_call_frame ON CLUSTER '{cluster}'
    COMMENT COLUMN `intrinsic_gas` 'Intrinsic tx cost from the transaction, at the prices of its block''s fork: base cost + calldata + initcode words + access list + EIP-7702 authorizations. The base is 21000 (53000 for a creation), and from Glamsterdam 12000 to 24000 by what the transaction does (EIP-2780). Excludes refunds and the calldata floor. Only populated for root frame (call_frame_id=0).';

ALTER TABLE fct_transaction_access_list_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `eip2930_gas` 'The warming charge: 2,400 per address plus 1,900 per key (EIP-2930), and from Glamsterdam 2,900 plus 2,000 (EIP-8038)';
