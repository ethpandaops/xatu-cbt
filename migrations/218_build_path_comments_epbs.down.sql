-- Restore the comments set in 180, 182, 183, 184 and 185.

ALTER TABLE fct_transaction_mempool_outcome_7d_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_via_known_relay` 'Whether the including block matched a known relay payload-delivered record, when outcome is included. False is not proof the block was locally built';

ALTER TABLE fct_transaction_mempool_outcome_7d ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_via_known_relay` 'Whether the including block matched a known relay payload-delivered record, when outcome is included. False is not proof the block was locally built';

ALTER TABLE fct_transaction_mempool_outcome_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_relay_delivered_count` 'Included observed transactions whose block matched a known relay payload-delivered record',
    COMMENT COLUMN `included_unknown_build_count` 'Included observed transactions whose block matched no known relay payload-delivered record. Not proof the block was locally built';

ALTER TABLE fct_transaction_mempool_outcome_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_relay_delivered_count` 'Included observed transactions whose block matched a known relay payload-delivered record',
    COMMENT COLUMN `included_unknown_build_count` 'Included observed transactions whose block matched no known relay payload-delivered record. Not proof the block was locally built';

ALTER TABLE fct_transaction_mempool_outcome_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_relay_delivered_count` 'Included observed transactions whose block matched a known relay payload-delivered record',
    COMMENT COLUMN `included_unknown_build_count` 'Included observed transactions whose block matched no known relay payload-delivered record. Not proof the block was locally built';

ALTER TABLE fct_transaction_mempool_outcome_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_relay_delivered_count` 'Included observed transactions whose block matched a known relay payload-delivered record',
    COMMENT COLUMN `included_unknown_build_count` 'Included observed transactions whose block matched no known relay payload-delivered record. Not proof the block was locally built';

ALTER TABLE fct_transaction_inclusion_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `relay_delivered_count` 'Included transactions whose block matched a known relay payload-delivered record',
    COMMENT COLUMN `unknown_build_count` 'Included transactions whose block matched no known relay payload-delivered record. Not proof the block was locally built';

ALTER TABLE fct_transaction_inclusion_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `relay_delivered_count` 'Included transactions whose block matched a known relay payload-delivered record',
    COMMENT COLUMN `unknown_build_count` 'Included transactions whose block matched no known relay payload-delivered record. Not proof the block was locally built';

ALTER TABLE fct_transaction_inclusion_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `relay_delivered_count` 'Included transactions whose block matched a known relay payload-delivered record',
    COMMENT COLUMN `unknown_build_count` 'Included transactions whose block matched no known relay payload-delivered record. Not proof the block was locally built';

ALTER TABLE fct_transaction_inclusion_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `relay_delivered_count` 'Included transactions whose block matched a known relay payload-delivered record',
    COMMENT COLUMN `unknown_build_count` 'Included transactions whose block matched no known relay payload-delivered record. Not proof the block was locally built';
