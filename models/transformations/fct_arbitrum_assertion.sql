---
table: fct_arbitrum_assertion
type: scheduled
schedule: "@every 10m"
tags:
  - execution
  - bridge
  - arbitrum
dependencies:
  - "{{transformation}}.int_arbitrum_rollup_event"
  - "{{transformation}}.dim_bridge_contract"
---
-- The current state of every Arbitrum rollup assertion: one row per chain and
-- assertion hash, the node hash before BoLD. Each run rewrites every assertion,
-- so later confirmations, rejections and rival assertions are picked up.
-- Before BoLD, confirmations and rejections name the node by number, which the
-- node's creation on the same rollup turns into its hash.
-- Confirmations follow one chain of assertions, so an unconfirmed assertion
-- whose parent has another child confirmed, or that was made before a confirmed
-- assertion of its rollup, is off that chain and can never be confirmed. BoLD
-- rollups emit no rejection event, so this is how their losing rivals become
-- rejected, at the block of that confirmation. Descendants of a rejected
-- assertion made after the next confirmation stay pending.
-- An assertion still open when dim_bridge_contract ends its rollup's role, as
-- when BoLD replaced the rollup, is superseded: nothing will resolve it.
-- An assertion with siblings has a rival claim on the same parent, which only a
-- challenge settles. The confirmation should carry the claimed block hash and
-- send root, and the rollup should hand that send root to the Outbox in the same
-- transaction.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
events AS (
    SELECT *
    FROM {{ index .dep "{{transformation}}" "int_arbitrum_rollup_event" "helpers" "from" }} FINAL
),
created AS (
    SELECT
        chain,
        assumeNotNull(assertion_hash) AS assertion_hash,
        argMin(contract, (block_number, log_index)) AS rollup,
        argMin(node_num, (block_number, log_index)) AS node_num,
        argMin(assumeNotNull(parent_assertion_hash), (block_number, log_index)) AS parent_assertion_hash,
        min(block_number) AS created_block_number,
        argMin(log_index, (block_number, log_index)) AS created_log_index,
        argMin(block_date_time, (block_number, log_index)) AS created_date_time,
        argMin(transaction_hash, (block_number, log_index)) AS created_transaction_hash,
        argMin(assumeNotNull(l2_block_hash), (block_number, log_index)) AS l2_block_hash,
        argMin(assumeNotNull(send_root), (block_number, log_index)) AS send_root,
        argMin(assumeNotNull(inbox_batch), (block_number, log_index)) AS inbox_batch,
        argMin(assumeNotNull(machine_status), (block_number, log_index)) AS machine_status,
        argMin(assumeNotNull(wasm_module_root), (block_number, log_index)) AS wasm_module_root,
        argMin(required_stake, (block_number, log_index)) AS required_stake,
        argMin(confirm_period_blocks, (block_number, log_index)) AS confirm_period_blocks
    FROM events
    WHERE event_name IN ('node_created', 'assertion_created')
    GROUP BY chain, assertion_hash
),
nodes AS (
    SELECT chain, rollup, assumeNotNull(node_num) AS node_num, assertion_hash
    FROM created
    WHERE node_num IS NOT NULL
),
outcomes AS (
    SELECT
        e.chain AS chain,
        if(e.assertion_hash IS NOT NULL, assumeNotNull(e.assertion_hash), n.assertion_hash) AS assertion_hash,
        e.event_name AS event_name,
        e.block_number AS block_number,
        e.block_date_time AS block_date_time,
        e.log_index AS log_index,
        e.transaction_hash AS transaction_hash,
        e.l2_block_hash AS l2_block_hash,
        e.send_root AS send_root
    FROM events AS e
    GLOBAL LEFT JOIN nodes AS n
        ON n.chain = e.chain AND n.rollup = e.contract AND n.node_num = ifNull(e.node_num, toUInt64(0))
    WHERE e.event_name IN ('node_confirmed', 'assertion_confirmed', 'node_rejected')
        AND (e.assertion_hash IS NOT NULL OR n.assertion_hash IS NOT NULL)
),
confirmations AS (
    SELECT
        chain,
        assertion_hash,
        min(block_number) AS confirmed_block_number,
        argMin(block_date_time, (block_number, log_index)) AS confirmed_date_time,
        argMin(transaction_hash, (block_number, log_index)) AS confirmed_transaction_hash,
        argMin(l2_block_hash, (block_number, log_index)) AS confirmed_l2_block_hash,
        argMin(send_root, (block_number, log_index)) AS confirmed_send_root
    FROM outcomes
    WHERE event_name IN ('node_confirmed', 'assertion_confirmed')
    GROUP BY chain, assertion_hash
),
rejections AS (
    SELECT
        chain,
        assertion_hash,
        min(block_number) AS rejected_block_number,
        argMin(block_date_time, (block_number, log_index)) AS rejected_date_time
    FROM outcomes
    WHERE event_name = 'node_rejected'
    GROUP BY chain, assertion_hash
),
chain_heads AS (
    SELECT
        a.chain AS chain,
        a.rollup AS rollup,
        c.confirmed_block_number AS confirmed_block_number,
        c.confirmed_date_time AS confirmed_date_time,
        toUInt64(a.created_block_number) * 1000000 + a.created_log_index AS created_position
    FROM created AS a
    GLOBAL INNER JOIN confirmations AS c ON c.chain = a.chain AND c.assertion_hash = a.assertion_hash
),
confirmed_children AS (
    SELECT
        a.chain AS chain,
        a.rollup AS rollup,
        a.parent_assertion_hash AS parent_assertion_hash,
        min(c.confirmed_block_number) AS confirmed_block_number,
        min(c.confirmed_date_time) AS confirmed_date_time
    FROM created AS a
    GLOBAL INNER JOIN confirmations AS c ON c.chain = a.chain AND c.assertion_hash = a.assertion_hash
    GROUP BY chain, rollup, parent_assertion_hash
),
siblings AS (
    SELECT chain, rollup, parent_assertion_hash, toUInt32(count() - 1) AS sibling_count
    FROM created
    GROUP BY chain, rollup, parent_assertion_hash
),
retired_rollups AS (
    SELECT chain, address
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE protocol = 'arbitrum' AND role = 'rollup'
    GROUP BY chain, address
    HAVING countIf(end_block IS NULL) = 0
),
root_updates AS (
    SELECT DISTINCT chain, transaction_hash, assumeNotNull(send_root) AS send_root
    FROM events
    WHERE event_name = 'send_root_updated'
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    a.chain AS chain,
    a.assertion_hash AS assertion_hash,
    a.rollup AS rollup,
    a.node_num AS node_num,
    a.parent_assertion_hash AS parent_assertion_hash,
    a.created_block_number AS block_number,
    a.created_date_time AS block_date_time,
    a.created_transaction_hash AS transaction_hash,
    a.l2_block_hash AS l2_block_hash,
    a.send_root AS send_root,
    a.inbox_batch AS inbox_batch,
    a.machine_status AS machine_status,
    a.wasm_module_root AS wasm_module_root,
    a.required_stake AS required_stake,
    a.confirm_period_blocks AS confirm_period_blocks,
    ifNull(s.sibling_count, 0) AS sibling_count,
    multiIf(
        c.assertion_hash IS NOT NULL, 'confirmed',
        r.assertion_hash IS NOT NULL OR k.confirmed_block_number IS NOT NULL OR h.confirmed_block_number IS NOT NULL, 'rejected',
        (a.chain, a.rollup) GLOBAL IN (SELECT chain, address FROM retired_rollups), 'superseded',
        'pending'
    ) AS status,
    c.confirmed_block_number AS confirmed_block_number,
    c.confirmed_date_time AS confirmed_date_time,
    c.confirmed_transaction_hash AS confirmed_transaction_hash,
    if(
        c.assertion_hash IS NULL,
        NULL,
        c.confirmed_l2_block_hash = a.l2_block_hash AND c.confirmed_send_root = a.send_root
    ) AS confirmation_matches_claim,
    if(c.assertion_hash IS NULL, NULL, u.transaction_hash IS NOT NULL) AS outbox_root_set,
    if(c.assertion_hash IS NULL, coalesce(r.rejected_block_number, k.confirmed_block_number, h.confirmed_block_number), NULL) AS rejected_block_number,
    if(c.assertion_hash IS NULL, coalesce(r.rejected_date_time, k.confirmed_date_time, h.confirmed_date_time), NULL) AS rejected_date_time
FROM created AS a
GLOBAL LEFT JOIN confirmations AS c ON c.chain = a.chain AND c.assertion_hash = a.assertion_hash
GLOBAL LEFT JOIN rejections AS r ON r.chain = a.chain AND r.assertion_hash = a.assertion_hash
GLOBAL ASOF LEFT JOIN chain_heads AS h
    ON h.chain = a.chain AND h.rollup = a.rollup AND toUInt64(a.created_block_number) * 1000000 + a.created_log_index < h.created_position
GLOBAL LEFT JOIN confirmed_children AS k
    ON k.chain = a.chain AND k.rollup = a.rollup AND k.parent_assertion_hash = a.parent_assertion_hash
GLOBAL LEFT JOIN siblings AS s ON s.chain = a.chain AND s.rollup = a.rollup AND s.parent_assertion_hash = a.parent_assertion_hash
GLOBAL LEFT JOIN root_updates AS u
    ON u.chain = c.chain AND u.transaction_hash = c.confirmed_transaction_hash AND u.send_root = c.confirmed_send_root
SETTINGS join_use_nulls = 1
