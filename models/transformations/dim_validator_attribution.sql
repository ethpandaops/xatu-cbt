---
table: dim_validator_attribution
type: scheduled
schedule: "@every 1h"
tags:
  - validator
  - entity
dependencies:
  - "{{transformation}}.int_validator_attribution_stakalytics"
  - "{{transformation}}.dim_node"
  - "{{transformation}}.dim_entity_address_seed"
  - "{{transformation}}.dim_validator"
---
-- Who stands behind each validator, as of each epoch: the first source that names a role wins.
--   1. Stakalytics (pintail.xyz/staking, CC BY 4.0), with the epochs each attribution held.
--   2. The Rocket Pool registry: the validator's node, under the Rocket Pool organisation.
--   3. Our own validator ranges (cartographoor), then dora's names files on networks other than mainnet.
--   4. The address seed: withdrawal addresses the retired MigaLabs labels named one way, mapped once to organisations.
--   5. Address match: a withdrawal address whose Stakalytics-attributed validators share one organisation.
--   6. Whale cluster: an otherwise unattributed withdrawal address holding at least 320 ETH.
-- Sources 2 to 6 have no history, so they fill every epoch of a validator Stakalytics leaves unattributed.
-- Stakalytics starts a validator's history at its first daily frame after activation, so its first interval is
-- written from epoch 0 to cover the validator while it is pending.
-- Join with ASOF LEFT JOIN on validator_index and epoch >= from_epoch.
{{ if eq .env.NETWORK (or .env.STAKALYTICS_NETWORK "mainnet") }}
-- Fail until a Stakalytics load is complete on every shard, so a fresh deployment never publishes attribution from
-- the fallbacks alone or from part of a load.
SELECT throwIf((
    SELECT count()
    FROM (
        SELECT count() AS rows, any(load_rows) AS expected
        FROM {{ index .dep "{{transformation}}" "int_validator_attribution_stakalytics" "helpers" "from" }}
        GROUP BY updated_date_time
    )
    WHERE rows = expected
) = 0, 'int_validator_attribution_stakalytics has no complete load');
{{ end }}
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    stakalytics AS (
        SELECT
            validator_index,
            if(interval_from_epoch = min(interval_from_epoch) OVER (PARTITION BY validator_index), 0, interval_from_epoch) AS from_epoch,
            organisation, allocator, allocator_basis,
            operator, operator_organisation, operator_basis, principal, custodian
        FROM (
            SELECT
                validator_index, from_epoch AS interval_from_epoch, organisation, allocator, allocator_basis,
                operator, operator_organisation, operator_basis, principal, custodian
            FROM {{ index .dep "{{transformation}}" "int_validator_attribution_stakalytics" "helpers" "from" }}
            -- Only the latest load every shard has fully received counts: a load reaches the shards one at a time, and
            -- the loader deletes the previous one asynchronously. A load holds each key once, so it is read without
            -- FINAL, which would pick a newer, incomplete load's rows.
            WHERE updated_date_time = (
                SELECT max(updated_date_time)
                FROM (
                    SELECT updated_date_time, count() AS rows, any(load_rows) AS expected
                    FROM {{ index .dep "{{transformation}}" "int_validator_attribution_stakalytics" "helpers" "from" }}
                    GROUP BY updated_date_time
                )
                WHERE rows = expected
            )
        )
    ),
    stakalytics_latest AS (
        SELECT
            validator_index,
            argMax(organisation, from_epoch) AS organisation,
            argMax(operator_organisation, from_epoch) AS operator_organisation
        FROM stakalytics
        GROUP BY validator_index
    ),
    validators AS (
        SELECT
            validator_index,
            lower(ifNull(withdrawal_address, '')) AS withdrawal_address,
            if(status IN ('withdrawal_possible', 'withdrawal_done', 'exited_unslashed', 'exited_slashed'), 0, ifNull(effective_balance, 0)) AS effective_balance
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} FINAL
    ),
    -- Platform disables the Rocket Pool models outside mainnet, and CBT won't load a model whose declared dependency is
    -- disabled, so fct_rocketpool_validator is read directly. It is empty where its model doesn't run.
    rocketpool AS (
        SELECT validator_index, concat('rocket-pool/node/', node_operator) AS operator
        FROM `{{ .self.database }}`.`fct_rocketpool_validator` FINAL
    ),
    nodes AS (
        SELECT
            validator_index,
            if(has(tags, 'source:cartographoor'), 'cartographoor', 'dora') AS node_source,
            source AS name
        FROM {{ index .dep "{{transformation}}" "dim_node" "helpers" "from" }} FINAL
        WHERE name NOT IN ('', 'unknown')
            AND (
                has(tags, 'source:cartographoor')
                -- Mainnet's ethseer rows are the retired MigaLabs labels, which only reach this table through the address seed.
                {{ if ne .env.NETWORK "mainnet" }}OR has(tags, 'source:ethseer'){{ end }}
            )
    ),
    seed AS (
        SELECT lower(withdrawal_address) AS withdrawal_address, organisation, operator_organisation
        FROM {{ index .dep "{{transformation}}" "dim_entity_address_seed" "helpers" "from" }} FINAL
    ),
    address_counts AS (
        SELECT v.withdrawal_address AS withdrawal_address, s.organisation AS organisation, s.operator_organisation AS operator_organisation, count() AS n
        FROM stakalytics_latest AS s
        GLOBAL INNER JOIN validators AS v ON v.validator_index = s.validator_index
        WHERE s.organisation != '' AND v.withdrawal_address != ''
        GROUP BY withdrawal_address, organisation, operator_organisation
    ),
    -- An address matches when at least two of its Stakalytics-attributed validators share the organisation and they are
    -- at least 90% of them, and the same for the operator organisation among those that have one.
    address_match AS (
        SELECT
            withdrawal_address,
            argMax(organisation, organisation_n) AS match_organisation,
            max(organisation_n) >= 2 AND max(organisation_n) >= 0.9 * any(address_n) AS organisation_match,
            argMaxIf(operator_organisation, operator_n, operator_organisation != '') AS match_operator_organisation,
            maxIf(operator_n, operator_organisation != '') >= 2
                AND maxIf(operator_n, operator_organisation != '') >= 0.9 * sumIf(n, operator_organisation != '') AS operator_match
        FROM (
            SELECT
                withdrawal_address, organisation, operator_organisation, n,
                sum(n) OVER (PARTITION BY withdrawal_address, organisation) AS organisation_n,
                sum(n) OVER (PARTITION BY withdrawal_address, operator_organisation) AS operator_n,
                sum(n) OVER (PARTITION BY withdrawal_address) AS address_n
            FROM address_counts
        )
        GROUP BY withdrawal_address
    ),
    fallback_named AS (
        SELECT
            v.validator_index AS validator_index,
            v.withdrawal_address AS withdrawal_address,
            v.effective_balance AS effective_balance,
            ifNull(s.organisation, '') AS stakalytics_organisation,
            multiIf(
                rp.operator != '', 'rocket-pool',
                n.name != '', n.name,
                sd.organisation != '', sd.organisation,
                am.organisation_match, am.match_organisation,
                ''
            ) AS named_organisation,
            multiIf(
                rp.operator != '', 'rocketpool',
                n.name != '', n.node_source,
                sd.organisation != '', 'address_seed',
                am.organisation_match, 'address_match',
                ''
            ) AS named_organisation_source,
            if(rp.operator != '', 'rocket-pool/reth', '') AS allocator,
            ifNull(rp.operator, '') AS operator,
            multiIf(
                n.name != '', n.name,
                sd.operator_organisation != '', sd.operator_organisation,
                am.organisation_match AND am.operator_match, am.match_operator_organisation,
                ''
            ) AS operator_organisation,
            multiIf(
                rp.operator != '', 'rocketpool',
                n.name != '', n.node_source,
                sd.operator_organisation != '', 'address_seed',
                am.organisation_match AND am.operator_match, 'address_match',
                ''
            ) AS operator_source
        FROM validators AS v
        GLOBAL LEFT JOIN stakalytics_latest AS s ON s.validator_index = v.validator_index
        GLOBAL LEFT JOIN rocketpool AS rp ON rp.validator_index = v.validator_index
        GLOBAL LEFT JOIN nodes AS n ON n.validator_index = v.validator_index
        GLOBAL LEFT JOIN seed AS sd ON sd.withdrawal_address = v.withdrawal_address AND v.withdrawal_address != ''
        GLOBAL LEFT JOIN address_match AS am ON am.withdrawal_address = v.withdrawal_address AND v.withdrawal_address != ''
        SETTINGS join_use_nulls = 0
    ),
    fallback AS (
        SELECT
            validator_index,
            named_organisation = '' AND withdrawal_address != ''
                AND sumIf(effective_balance, stakalytics_organisation = '' AND named_organisation = '') OVER (PARTITION BY withdrawal_address) >= 320000000000 AS whale,
            if(whale, concat('whale_', withdrawal_address), named_organisation) AS organisation,
            if(whale, 'whale_cluster', named_organisation_source) AS organisation_source,
            allocator,
            operator,
            operator_organisation,
            operator_source
        FROM fallback_named
    ),
    attribution AS (
        SELECT
            ifNull(s.validator_index, f.validator_index) AS validator_index,
            s.validator_index IS NOT NULL AS in_stakalytics,
            ifNull(s.from_epoch, 0) AS from_epoch,
            if(s.organisation != '', s.organisation, ifNull(f.organisation, '')) AS organisation,
            if(s.organisation != '', s.allocator, ifNull(f.allocator, '')) AS allocator,
            -- The Rocket Pool registry knows each validator's node, where Stakalytics may only infer an operator from graffiti.
            multiIf(f.operator_source = 'rocketpool', f.operator, s.operator != '', s.operator, ifNull(f.operator, '')) AS operator,
            if(s.operator_organisation != '', s.operator_organisation, ifNull(f.operator_organisation, '')) AS operator_organisation,
            ifNull(s.principal, '') AS principal,
            ifNull(s.custodian, '') AS custodian,
            if(s.organisation != '', 'stakalytics', ifNull(f.organisation_source, '')) AS organisation_source,
            if(s.organisation != '', s.allocator_basis, '') AS stakalytics_organisation_basis,
            multiIf(f.operator_source = 'rocketpool', 'rocketpool', s.operator != '' OR s.operator_organisation != '', 'stakalytics', ifNull(f.operator_source, '')) AS operator_source,
            if(s.operator != '' OR s.operator_organisation != '', s.operator_basis, '') AS stakalytics_operator_basis
        FROM stakalytics AS s
        GLOBAL FULL OUTER JOIN fallback AS f ON f.validator_index = s.validator_index
        SETTINGS join_use_nulls = 1
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    validator_index,
    from_epoch,
    leadInFrame(toNullable(from_epoch)) OVER (PARTITION BY validator_index ORDER BY from_epoch ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS to_epoch,
    organisation,
    allocator,
    operator,
    operator_organisation,
    principal,
    custodian,
    organisation_source,
    if(organisation_source = 'stakalytics', stakalytics_organisation_basis, transform(organisation_source, ['rocketpool', 'cartographoor', 'dora', 'address_seed', 'address_match', 'whale_cluster'], ['derived', 'asserted', 'asserted', 'legacy', 'inferred', 'inferred'], '')) AS organisation_basis,
    operator_source,
    if(operator_source = 'stakalytics', stakalytics_operator_basis, transform(operator_source, ['rocketpool', 'cartographoor', 'dora', 'address_seed', 'address_match', 'whale_cluster'], ['derived', 'asserted', 'asserted', 'legacy', 'inferred', 'inferred'], '')) AS operator_basis
FROM attribution
WHERE in_stakalytics OR organisation != '' OR operator != '' OR operator_organisation != '';

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
-- Finish the ON CLUSTER task without waiting for every replica, so a replica that is down can't leave it stuck in the DDL queue
SETTINGS lightweight_deletes_sync = 0
{{ end }};
