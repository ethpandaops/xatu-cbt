-- From Gloas (ePBS) int_block_mev_canonical holds the slots an external builder won with a bid, not MEV-Boost
-- relay deliveries, so the mempool outcome, transaction inclusion and block proposal columns that join it count
-- builder-built blocks after the fork. Their comments now say so. Comments live on both the _local and the Distributed table, so both are updated.

ALTER TABLE fct_transaction_mempool_outcome_7d_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_via_known_relay` 'Whether an external builder built the including block, when outcome is included: a known MEV-Boost relay delivered it before Gloas, and a builder bid won its slot from Gloas on (ePBS). Before Gloas, false is not proof the block was locally built. From Gloas on, false means the proposer built it';

ALTER TABLE fct_transaction_mempool_outcome_7d ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_via_known_relay` 'Whether an external builder built the including block, when outcome is included: a known MEV-Boost relay delivered it before Gloas, and a builder bid won its slot from Gloas on (ePBS). Before Gloas, false is not proof the block was locally built. From Gloas on, false means the proposer built it';

ALTER TABLE fct_transaction_mempool_outcome_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_relay_delivered_count` 'Included observed transactions whose block an external builder built: delivered by a known MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS)',
    COMMENT COLUMN `included_unknown_build_count` 'Included observed transactions whose block no external builder is known to have built. Before Gloas not proof the block was locally built. From Gloas on the proposer built it';

ALTER TABLE fct_transaction_mempool_outcome_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_relay_delivered_count` 'Included observed transactions whose block an external builder built: delivered by a known MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS)',
    COMMENT COLUMN `included_unknown_build_count` 'Included observed transactions whose block no external builder is known to have built. Before Gloas not proof the block was locally built. From Gloas on the proposer built it';

ALTER TABLE fct_transaction_mempool_outcome_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_relay_delivered_count` 'Included observed transactions whose block an external builder built: delivered by a known MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS)',
    COMMENT COLUMN `included_unknown_build_count` 'Included observed transactions whose block no external builder is known to have built. Before Gloas not proof the block was locally built. From Gloas on the proposer built it';

ALTER TABLE fct_transaction_mempool_outcome_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `included_relay_delivered_count` 'Included observed transactions whose block an external builder built: delivered by a known MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS)',
    COMMENT COLUMN `included_unknown_build_count` 'Included observed transactions whose block no external builder is known to have built. Before Gloas not proof the block was locally built. From Gloas on the proposer built it';

ALTER TABLE fct_transaction_inclusion_hourly_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `relay_delivered_count` 'Included transactions whose block an external builder built: delivered by a known MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS)',
    COMMENT COLUMN `unknown_build_count` 'Included transactions whose block no external builder is known to have built. Before Gloas not proof the block was locally built. From Gloas on the proposer built it';

ALTER TABLE fct_transaction_inclusion_hourly ON CLUSTER '{cluster}'
    COMMENT COLUMN `relay_delivered_count` 'Included transactions whose block an external builder built: delivered by a known MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS)',
    COMMENT COLUMN `unknown_build_count` 'Included transactions whose block no external builder is known to have built. Before Gloas not proof the block was locally built. From Gloas on the proposer built it';

ALTER TABLE fct_transaction_inclusion_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `relay_delivered_count` 'Included transactions whose block an external builder built: delivered by a known MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS)',
    COMMENT COLUMN `unknown_build_count` 'Included transactions whose block no external builder is known to have built. Before Gloas not proof the block was locally built. From Gloas on the proposer built it';

ALTER TABLE fct_transaction_inclusion_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `relay_delivered_count` 'Included transactions whose block an external builder built: delivered by a known MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS)',
    COMMENT COLUMN `unknown_build_count` 'Included transactions whose block no external builder is known to have built. Before Gloas not proof the block was locally built. From Gloas on the proposer built it';

ALTER TABLE fct_block_proposal_by_client_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_block_proposal_by_client_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_block_proposal_by_client_pair_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_block_proposal_by_client_pair_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_block_proposal_by_entity_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_block_proposal_by_entity_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_block_proposal_by_entity_group_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_block_proposal_by_entity_group_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_validator_performance_by_entity_rolling_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';

ALTER TABLE fct_validator_performance_by_entity_rolling ON CLUSTER '{cluster}'
    COMMENT COLUMN `mev_block_count` 'Canonical blocks an external builder built: delivered by an MEV-Boost relay before Gloas, won with a builder bid from Gloas on (ePBS). The rest were built by the proposer, or before Gloas by no known relay',
    COMMENT COLUMN `avg_mev_value_eth` 'Mean value of the externally built blocks in ETH: the relay-reported value before Gloas, the winning bid plus its trusted execution payment from Gloas on. NULL when there were none';
