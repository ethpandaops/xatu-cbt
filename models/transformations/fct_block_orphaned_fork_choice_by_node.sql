---
table: fct_block_orphaned_fork_choice_by_node
type: incremental
interval:
  type: slot
  max: 21600
fill:
  # A contest is judged from the dumps up to 97 slots after its parent block, so the range stays that far behind them.
  buffer: 1164
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 1m"
tags:
  - slot
  - block
  - orphaned
  - fork_choice
  - head
dependencies:
  - "{{external}}.beacon_api_eth_v1_debug_fork_choice_summary"
  - "{{transformation}}.fct_block_head"
---
-- A dump's summary lists each branch that leaves the node's heaviest chain: its newest block, the slot where it
-- leaves, the weight of its first block and the weight of the heaviest chain's block after that slot. The parent links
-- in fct_block_head name those first blocks, so every child of a parent block that a node held next to another is a
-- side, with its weight. The range holds the contests whose parent block's slot falls in it. A contest takes the sides
-- that arrive within 64 slots of the parent and is judged from the dumps up to 33 slots after that. Every node that
-- polled then votes for the parent's child on the heaviest chain of its last of those dumps. The child with most votes
-- wins. A contest is dropped when fewer nodes vote at its parent than half of those that held it, as the parent lost
-- lower down. Every block on the other sides is orphaned and gets a row for each node that held its side next to the
-- winner.
INSERT INTO
  `{{ .self.database }}`.`{{ .self.table }}`
WITH
-- fct_block_head's blocks in the range sorted by root, read once as a constant so a parent is found by binary search
(
    SELECT
        arraySort(groupArray((
            toString(block_root),
            toString(parent_root),
            slot,
            slot_start_date_time,
            epoch,
            epoch_start_date_time
        )))
    FROM {{ index .dep "{{transformation}}" "fct_block_head" "helpers" "from" }} FINAL
    WHERE slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }}) + INTERVAL 1164 SECOND
) AS block_list,
arrayMap(x -> x.1, block_list) AS block_roots,
arrayMap(x -> indexOfAssumeSorted(block_roots, x.2), block_list) AS block_parents,
arrayMap(x -> x.3, block_list) AS block_slots,
-- Each block's ancestors down to 97 slots below it, with the ancestor's child on the way down
ancestry AS (
    SELECT
        block_list[chain[1]].1 AS seed_root,
        if(k = 1, '', block_list[chain[k - 1]].1) AS child_root,
        block_list[chain[k]].1 AS block_root,
        block_list[chain[k]].2 AS parent_root,
        block_list[chain[k]].3 AS slot,
        block_list[chain[k]].4 AS slot_start_date_time,
        block_list[chain[k]].5 AS epoch,
        block_list[chain[k]].6 AS epoch_start_date_time
    FROM (
        SELECT
            arrayFold(
                (acc, step) -> if(
                    block_parents[acc[-1]] > 0 AND block_slots[acc[-1]] + 97 > block_slots[acc[1]],
                    arrayPushBack(acc, toUInt64(block_parents[acc[-1]])),
                    acc
                ),
                range(97),
                [toUInt64(i)]
            ) AS chain
        FROM (SELECT arrayJoin(arrayEnumerate(block_list)) AS i)
    )
    ARRAY JOIN arrayEnumerate(chain) AS k
),
-- Per dump and fork slot up to 97 slots below it: each branch's tip with its first block's weight, the heaviest block
-- with the weight of the heaviest chain's block after the fork, and for a reorg dump the old and new heads
side_rows AS (
    SELECT
        meta_client_name,
        meta_consensus_implementation,
        meta_consensus_version,
        event_date_time,
        trigger,
        wallclock_slot,
        side.1 AS fork_slot,
        side.2 AS seed_root,
        side.3 AS weight,
        side.4 AS kind
    FROM (
        SELECT
            meta_client_name,
            meta_consensus_implementation,
            meta_consensus_version,
            event_date_time,
            trigger,
            wallclock_slot,
            toString(heaviest_block_root) AS heaviest_root,
            arrayMap(r -> toString(r), branch_tip_roots) AS tip_roots,
            arrayFilter(
                i -> tip_roots[i] != heaviest_root
                    AND branch_fork_slots[i] > 0
                    AND branch_fork_slots[i] < heaviest_slot
                    AND branch_fork_slots[i] + 97 >= wallclock_slot,
                arrayEnumerate(tip_roots)
            ) AS contested,
            arrayConcat(
                arrayMap(i -> (branch_fork_slots[i], tip_roots[i], branch_weights[i], 'branch'), contested),
                arrayMap(i -> (branch_fork_slots[i], heaviest_root, branch_heaviest_chain_weights[i], 'heaviest'), contested),
                arrayFilter(
                    s -> trigger = 'reorg' AND s.2 != '',
                    arrayFlatten(arrayMap(
                        f -> [
                            (f, toString(ifNull(reorg_old_head_block, '')), toUInt64(0), 'old'),
                            (f, toString(ifNull(reorg_new_head_block, '')), toUInt64(0), 'new')
                        ],
                        arrayDistinct(arrayMap(i -> branch_fork_slots[i], contested))
                    ))
                )
            ) AS sides
        FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_debug_fork_choice_summary" "helpers" "from" }} FINAL
        WHERE wallclock_slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }}) + INTERVAL 1164 SECOND
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
    ARRAY JOIN sides AS side
),
-- Each side's first block after the fork and its blocks above the fork. A walk that loses the chain before the fork
-- slot names no fork block, and the side is left out.
seeds AS (
    SELECT
        s.seed_root AS seed_root,
        s.fork_slot AS fork_slot,
        argMinIf((a.block_root, a.slot, a.parent_root), a.slot, a.slot > s.fork_slot) AS first_block,
        argMaxIf((a.block_root, a.slot, a.slot_start_date_time), a.slot, a.slot <= s.fork_slot) AS fork_block,
        groupArrayIf((a.block_root, a.slot, a.slot_start_date_time, a.epoch, a.epoch_start_date_time), a.slot > s.fork_slot) AS side_blocks
    FROM (SELECT DISTINCT seed_root, fork_slot FROM side_rows) AS s
    INNER JOIN ancestry AS a ON a.seed_root = s.seed_root
    GROUP BY s.seed_root, s.fork_slot
    HAVING fork_block.2 = fork_slot
        AND first_block.3 = fork_block.1
        AND fork_block.3 BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
),
resolved AS (
    SELECT
        s.meta_client_name AS meta_client_name,
        s.meta_consensus_implementation AS meta_consensus_implementation,
        s.meta_consensus_version AS meta_consensus_version,
        s.event_date_time AS event_date_time,
        s.trigger AS trigger,
        s.wallclock_slot AS wallclock_slot,
        s.fork_slot AS fork_slot,
        s.kind AS kind,
        s.weight AS weight,
        s.seed_root AS seed_root,
        r.first_block AS first_block,
        r.fork_block AS fork_block
    FROM side_rows AS s
    INNER JOIN seeds AS r ON r.seed_root = s.seed_root AND r.fork_slot = s.fork_slot
    WHERE s.kind IN ('old', 'new') OR r.first_block.2 <= s.fork_slot + 64
),
-- One row per dump and parent block: every side with its slot and weight, and the reorg's sides
dump_views AS (
    SELECT
        meta_client_name,
        event_date_time,
        trigger,
        any(wallclock_slot) AS wallclock_slot,
        any(meta_consensus_implementation) AS meta_consensus_implementation,
        any(meta_consensus_version) AS meta_consensus_version,
        fork_slot,
        fork_block.1 AS fork_root,
        groupUniqArrayIf((first_block.1, first_block.2, weight), kind IN ('branch', 'heaviest')) AS sides,
        anyIf(first_block.1, kind = 'old') AS old_side,
        anyIf(first_block.1, kind = 'new') AS new_side,
        groupUniqArrayIf((first_block.1, seed_root), kind IN ('branch', 'heaviest')) AS side_seeds
    FROM resolved
    GROUP BY meta_client_name, event_date_time, trigger, fork_slot, fork_root
    HAVING length(sides) > 1
),
node_views AS (
    SELECT
        meta_client_name,
        argMax(meta_consensus_implementation, (event_date_time, trigger)) AS meta_consensus_implementation,
        argMax(meta_consensus_version, (event_date_time, trigger)) AS meta_consensus_version,
        fork_slot,
        fork_root,
        groupArray((wallclock_slot, toUnixTimestamp64Milli(event_date_time), trigger, event_date_time, sides, old_side, new_side)) AS dumps,
        groupUniqArrayArray(side_seeds) AS side_seeds
    FROM dump_views
    WHERE wallclock_slot <= fork_slot + 97
    GROUP BY meta_client_name, fork_slot, fork_root
),
-- Each node's heaviest block in its last dump of every wall clock slot, and the next slot it dumped in
heads AS (
    SELECT
        meta_client_name,
        wallclock_slot,
        head_root,
        leadInFrame(wallclock_slot, 1, toUInt32(4294967295)) OVER (
            PARTITION BY meta_client_name ORDER BY wallclock_slot ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING
        ) AS next_slot
    FROM (
        SELECT
            meta_client_name,
            wallclock_slot,
            argMax(toString(heaviest_block_root), (event_date_time, trigger)) AS head_root
        FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_debug_fork_choice_summary" "helpers" "from" }} FINAL
        WHERE wallclock_slot_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }}) + INTERVAL 1164 SECOND
            AND meta_network_name = '{{ .env.NETWORK }}'
        GROUP BY meta_client_name, wallclock_slot
    )
),
-- A node's vote at a parent block: the parent's child on the heaviest chain of its last dump up to 97 slots after it
votes AS (
    SELECT
        a.block_root AS fork_root,
        groupArray((h.meta_client_name, a.child_root)) AS node_votes
    FROM heads AS h
    INNER JOIN ancestry AS a ON a.seed_root = h.head_root
    WHERE a.child_root != ''
        AND a.slot + 97 >= h.wallclock_slot
        AND a.slot + 97 < h.next_slot
    GROUP BY a.block_root
),
-- The child most nodes voted for, then the higher root. A contest is kept only when more nodes vote at its parent than
-- half of those that held it.
contests AS (
    SELECT
        v.*,
        w.node_votes AS node_votes,
        arrayReverseSort(arrayMap(
            r -> (arrayCount(x -> x.2 = r, w.node_votes), r),
            arrayDistinct(arrayMap(x -> x.2, w.node_votes))
        ))[1].2 AS winning_root,
        arrayFlatten(arrayMap(d -> d.5, v.dumps)) AS seen_sides
    FROM (
        SELECT *, count() OVER (PARTITION BY fork_slot, fork_root) AS holders
        FROM node_views
    ) AS v
    INNER JOIN votes AS w ON w.fork_root = v.fork_root
    WHERE length(w.node_votes) * 2 > v.holders
),
orphaned_sides AS (
    SELECT
        meta_client_name,
        meta_consensus_implementation,
        meta_consensus_version,
        fork_slot,
        fork_root,
        winning_root,
        orphaned_root,
        arrayFirst(s -> s.1 = orphaned_root, seen_sides).2 AS orphaned_slot,
        arrayFirst(s -> s.1 = winning_root, seen_sides).2 AS winning_slot,
        greatest(orphaned_slot, winning_slot) AS contest_slot,
        -- The last dump in the newer block's slot that held both, else the first one after it
        arrayReverseSort(
            d -> (d.1 <= contest_slot, if(d.1 <= contest_slot, d.2, -d.2), d.3),
            arrayFilter(d -> has(arrayMap(s -> s.1, d.5), orphaned_root) AND has(arrayMap(s -> s.1, d.5), winning_root), dumps)
        )[1] AS decision,
        has(node_votes, (meta_client_name, winning_root))
            AND arrayExists(d -> d.6 = orphaned_root AND d.7 != '' AND d.7 != orphaned_root, dumps) AS moved,
        arrayMap(x -> x.2, arrayFilter(x -> x.1 = orphaned_root, side_seeds)) AS orphaned_seeds
    FROM contests
    ARRAY JOIN arrayFilter(r -> r != winning_root, arrayDistinct(arrayMap(s -> s.1, seen_sides))) AS orphaned_root
)
-- The orphaned blocks are those above the fork on the losing side's walks this node held
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    orphaned.2 AS slot,
    orphaned.3 AS slot_start_date_time,
    orphaned.4 AS epoch,
    orphaned.5 AS epoch_start_date_time,
    orphaned.1 AS orphaned_block_root,
    o.orphaned_root AS orphaned_branch_block_root,
    o.orphaned_slot AS orphaned_branch_slot,
    arrayFirst(s -> s.1 = o.orphaned_root, o.decision.5).3 AS orphaned_weight,
    o.winning_root AS winning_block_root,
    o.winning_slot AS winning_slot,
    arrayFirst(s -> s.1 = o.winning_root, o.decision.5).3 AS winning_weight,
    o.fork_slot AS fork_slot,
    o.fork_root AS fork_block_root,
    o.meta_client_name AS meta_client_name,
    o.meta_consensus_implementation AS meta_consensus_implementation,
    o.meta_consensus_version AS meta_consensus_version,
    o.meta_consensus_implementation IN ('prysm', 'tysm', 'nimbus', 'lodestar') AS proposer_boost_included,
    o.moved AS moved,
    o.decision.1 AS fork_choice_slot,
    o.decision.4 AS fork_choice_date_time
FROM orphaned_sides AS o
ARRAY JOIN o.orphaned_seeds AS seed
INNER JOIN seeds AS sd ON sd.seed_root = seed AND sd.fork_slot = o.fork_slot
ARRAY JOIN sd.side_blocks AS orphaned
WHERE o.decision.1 > 0
LIMIT 1 BY orphaned_block_root, meta_client_name, fork_block_root
