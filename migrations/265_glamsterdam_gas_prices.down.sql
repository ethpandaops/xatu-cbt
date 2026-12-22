ALTER TABLE fct_transaction_access_list_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `eip2930_gas` '2,400 per address plus 1,900 per key, the EIP-2930 warming charge';

ALTER TABLE int_transaction_call_frame ON CLUSTER '{cluster}'
    COMMENT COLUMN `intrinsic_gas` 'Intrinsic tx cost from the transaction: 21000 (53000 for a creation) + calldata + initcode words + access list + EIP-7702 authorizations. Excludes refunds and the calldata floor. Only populated for root frame (call_frame_id=0).';

ALTER TABLE int_transaction_call_frame ON CLUSTER '{cluster}'
    COMMENT COLUMN `calldata_floor_gas` 'EIP-7623 calldata floor, 21000 + 10 * (zero input bytes + 4 * non-zero input bytes). The receipt is max(intrinsic_gas + gas_cumulative - min(gas_refund, (intrinsic_gas + gas_cumulative) / 5), calldata_floor_gas). Only populated for root frame (call_frame_id=0) from Prague, NULL before';

ALTER TABLE int_transaction_call_frame ON CLUSTER '{cluster}'
    DROP COLUMN IF EXISTS `state_gas`;

ALTER TABLE int_transaction_call_frame_opcode_gas ON CLUSTER '{cluster}'
    DROP COLUMN IF EXISTS `state_gas`;

ALTER TABLE fct_transaction_access_list_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `eip2930_gas` '2,400 per address plus 1,900 per key, the EIP-2930 warming charge';

ALTER TABLE int_transaction_call_frame_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `intrinsic_gas` 'Intrinsic tx cost from the transaction: 21000 (53000 for a creation) + calldata + initcode words + access list + EIP-7702 authorizations. Excludes refunds and the calldata floor. Only populated for root frame (call_frame_id=0).';

ALTER TABLE int_transaction_call_frame_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `calldata_floor_gas` 'EIP-7623 calldata floor, 21000 + 10 * (zero input bytes + 4 * non-zero input bytes). The receipt is max(intrinsic_gas + gas_cumulative - min(gas_refund, (intrinsic_gas + gas_cumulative) / 5), calldata_floor_gas). Only populated for root frame (call_frame_id=0) from Prague, NULL before';

ALTER TABLE int_transaction_call_frame_local ON CLUSTER '{cluster}'
    DROP COLUMN IF EXISTS `state_gas`;

ALTER TABLE int_transaction_call_frame_opcode_gas_local ON CLUSTER '{cluster}'
    DROP COLUMN IF EXISTS `state_gas`;
