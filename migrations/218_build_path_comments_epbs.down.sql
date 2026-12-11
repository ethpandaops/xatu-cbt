-- Restore the comments set in 131, 134, 139, 143, 180, 182, 183, 184 and 185.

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

ALTER TABLE fct_block_proposal_by_client_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_block_proposal_by_client_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_block_proposal_by_client_pair_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_block_proposal_by_client_pair_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_block_proposal_by_entity_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_block_proposal_by_entity_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_block_proposal_by_entity_group_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_block_proposal_by_entity_group_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_validator_performance_by_entity_rolling_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';

ALTER TABLE fct_validator_performance_by_entity_rolling ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks delivered by an MEV relay, the rest were built locally',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean relay-reported value of the MEV blocks in ETH, NULL when there were none';
