CREATE TABLE fct_block_orphaned_fork_choice_by_node_local ON CLUSTER '{cluster}' (
    `updated_date_time` DateTime COMMENT 'Timestamp when the record was last updated' CODEC(DoubleDelta, ZSTD(1)),
    `slot` UInt32 COMMENT 'The slot number of the orphaned block' CODEC(DoubleDelta, ZSTD(1)),
    `slot_start_date_time` DateTime COMMENT 'The wall clock time when the slot of the orphaned block started' CODEC(DoubleDelta, ZSTD(1)),
    `epoch` UInt32 COMMENT 'The epoch number containing the slot' CODEC(DoubleDelta, ZSTD(1)),
    `epoch_start_date_time` DateTime COMMENT 'The wall clock time when the epoch started' CODEC(DoubleDelta, ZSTD(1)),
    `orphaned_block_root` String COMMENT 'Root of a block on a branch that lost to winning_block_root in the node''s fork choice. Every block of the losing branch has a row' CODEC(ZSTD(1)),
    `orphaned_branch_block_root` String COMMENT 'Root of the losing branch''s first block after fork_block_root, the block orphaned_weight belongs to. Equal to orphaned_block_root unless the orphaned block''s parent is orphaned too' CODEC(ZSTD(1)),
    `orphaned_branch_slot` UInt32 COMMENT 'The slot number of orphaned_branch_block_root' CODEC(DoubleDelta, ZSTD(1)),
    `orphaned_weight` UInt64 COMMENT 'Fork choice weight of orphaned_branch_block_root in Gwei as the node reported it in the dump of fork_choice_date_time, which counts the votes for every block on the losing branch. Lighthouse and Grandine leave proposer boost out of the weights they report, and Teku does at times, see proposer_boost_included' CODEC(ZSTD(1)),
    `winning_block_root` String COMMENT 'Root of the child of fork_block_root that won: the one on most nodes'' heaviest chains in their last dump up to 97 slots after fork_block_root' CODEC(ZSTD(1)),
    `winning_slot` UInt32 COMMENT 'The slot number of winning_block_root' CODEC(DoubleDelta, ZSTD(1)),
    `winning_weight` UInt64 COMMENT 'Fork choice weight of winning_block_root in Gwei as the node reported it in the dump of fork_choice_date_time, which counts the votes for every block after it on its chain. Lighthouse and Grandine leave proposer boost out of the weights they report, and Teku does at times, see proposer_boost_included' CODEC(ZSTD(1)),
    `fork_slot` UInt32 COMMENT 'The slot number of fork_block_root' CODEC(DoubleDelta, ZSTD(1)),
    `fork_block_root` String COMMENT 'Root of the parent of orphaned_branch_block_root and winning_block_root, the last block the losing branch and the winning chain share' CODEC(ZSTD(1)),
    `meta_client_name` LowCardinality(String) COMMENT 'Name of the sentry whose beacon node''s fork choice held both blocks' CODEC(ZSTD(1)),
    `meta_consensus_implementation` LowCardinality(String) COMMENT 'Consensus client of the beacon node, empty for history backfilled from Forky that does not name it' CODEC(ZSTD(1)),
    `meta_consensus_version` LowCardinality(String) COMMENT 'Consensus client version of the beacon node in its last dump of the contest, empty when the dump does not name it' CODEC(ZSTD(1)),
    `proposer_boost_included` Bool COMMENT 'Whether the node''s client is known to include proposer boost in the fork choice weights it reports, a property of the client rather than of this dump. True for prysm, tysm, nimbus and lodestar. False for lighthouse and grandine, which leave the boost out, for teku, which leaves it out at times even where this dump''s weights include it, for other clients and for an empty meta_consensus_implementation. Without the boost, a block in its own slot can show far less weight than the node gives it, down to 0' CODEC(ZSTD(1)),
    `moved` Bool COMMENT 'Whether a chain reorg event of the node within 97 slots of fork_block_root took its head off the losing branch, and the node''s heaviest chain 97 slots after fork_block_root ran through winning_block_root' CODEC(ZSTD(1)),
    `fork_choice_slot` UInt32 COMMENT 'Wall clock slot of the dump the weights come from: the last dump in the slot of the newer of orphaned_branch_block_root and winning_block_root that held both, else the first dump after that slot that did' CODEC(DoubleDelta, ZSTD(1)),
    `fork_choice_date_time` DateTime64(3) COMMENT 'When the sentry requested the dump of fork_choice_slot from its beacon node' CODEC(DoubleDelta, ZSTD(1))
) ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/{installation}/{cluster}/tables/{shard}/{database}/{table}',
    '{replica}',
    `updated_date_time`
) PARTITION BY toStartOfMonth(slot_start_date_time)
ORDER BY
    (`slot_start_date_time`, `orphaned_block_root`, `meta_client_name`, `fork_block_root`)
SETTINGS
    deduplicate_merge_projection_mode = 'rebuild'
COMMENT 'One row per orphaned block per beacon node whose fork choice held its branch next to the block that won, with both blocks'' fork choice weights as the node reported them. From the fork choice dumps of the sentries that poll fork choice, for losing branches that start within 64 slots of their parent. A block whose branch lost at two parent blocks has a row for each';

CREATE TABLE fct_block_orphaned_fork_choice_by_node ON CLUSTER '{cluster}' AS fct_block_orphaned_fork_choice_by_node_local ENGINE = Distributed(
    '{cluster}',
    currentDatabase(),
    fct_block_orphaned_fork_choice_by_node_local,
    cityHash64(`slot_start_date_time`, `orphaned_block_root`)
);

ALTER TABLE fct_block_orphaned_fork_choice_by_node_local ON CLUSTER '{cluster}'
ADD PROJECTION p_by_slot
(
    SELECT *
    ORDER BY (`slot`, `orphaned_block_root`, `meta_client_name`, `fork_block_root`)
);
