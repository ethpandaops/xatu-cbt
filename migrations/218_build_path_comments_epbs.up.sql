-- From Gloas (ePBS) int_block_mev_canonical holds the slots an external builder won with a bid, not MEV-Boost
-- relay deliveries, so the mempool outcome and inclusion columns that join it count builder-built blocks after the
-- fork. Their comments now say so. Comments live on both the _local and the Distributed table, so both are updated.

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
