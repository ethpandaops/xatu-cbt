---
table: dim_validator_label
type: scheduled
schedule: "@every 1h"
tags:
  - validator
  - entity
dependencies:
  - "{{transformation}}.dim_validator_attribution"
  - "{{transformation}}.int_validator_attribution_stakalytics"
  - "{{transformation}}.dim_stakalytics_entity"
  - "{{transformation}}.dim_validator"
  - "{{transformation}}.dim_entity_alias"
---
-- One row per label of each attribution role, from the validators' current attribution: its display name and the
-- evidence behind it. source and basis are the ones most of its validators carry, and method is the Stakalytics
-- method behind most of them. A label without a Stakalytics entity shows, for an operator organisation, the
-- Stakalytics name of its validators' most common operator without a Lido programme suffix such as " - PTO", and for
-- an organisation, its retired MigaLabs name where that is more than the label in other case or with underscores.
-- A short curated list names the labels none of these spell out, including ebunker, whose Stakalytics name is its id.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    current AS (
        SELECT
            validator_index,
            argMax(organisation, from_epoch) AS organisation,
            argMax(allocator, from_epoch) AS allocator,
            argMax(operator_organisation, from_epoch) AS operator_organisation,
            argMax(operator, from_epoch) AS operator,
            argMax(principal, from_epoch) AS principal,
            argMax(custodian, from_epoch) AS custodian,
            argMax(organisation_source, from_epoch) AS organisation_source,
            argMax(organisation_basis, from_epoch) AS organisation_basis,
            argMax(operator_source, from_epoch) AS operator_source,
            argMax(operator_basis, from_epoch) AS operator_basis
        FROM {{ index .dep "{{transformation}}" "dim_validator_attribution" "helpers" "from" }} FINAL
        GROUP BY validator_index
    ),
    methods AS (
        SELECT
            validator_index,
            argMax(allocator_method, from_epoch) AS allocator_method,
            argMax(operator_method, from_epoch) AS operator_method
        FROM {{ index .dep "{{transformation}}" "int_validator_attribution_stakalytics" "helpers" "from" }}
        -- The same Stakalytics load dim_validator_attribution reads: the latest every shard has fully received, read
        -- without FINAL as each load is its own row set.
        WHERE updated_date_time = (
            SELECT max(updated_date_time)
            FROM (
                SELECT updated_date_time, count() AS rows, any(load_rows) AS expected
                FROM {{ index .dep "{{transformation}}" "int_validator_attribution_stakalytics" "helpers" "from" }}
                GROUP BY updated_date_time
            )
            WHERE rows = expected
        )
        GROUP BY validator_index
    ),
    statuses AS (
        SELECT validator_index, status
        FROM {{ index .dep "{{transformation}}" "dim_validator" "helpers" "from" }} FINAL
    ),
    labels AS (
        SELECT role, label, source, basis, method, c.operator AS operator, s.status IN ('active_ongoing', 'active_exiting', 'active_slashed') AS active
        FROM current AS c
        GLOBAL LEFT JOIN methods AS m ON m.validator_index = c.validator_index
        GLOBAL LEFT JOIN statuses AS s ON s.validator_index = c.validator_index
        ARRAY JOIN
            ['organisation', 'allocator', 'operator_organisation', 'operator', 'principal', 'custodian'] AS role,
            [c.organisation, c.allocator, c.operator_organisation, c.operator, c.principal, c.custodian] AS label,
            [c.organisation_source, c.organisation_source, c.operator_source, c.operator_source, 'stakalytics', 'stakalytics'] AS source,
            [c.organisation_basis, c.organisation_basis, c.operator_basis, c.operator_basis, '', ''] AS basis,
            [if(c.organisation_source = 'stakalytics', m.allocator_method, ''), if(c.organisation_source = 'stakalytics', m.allocator_method, ''),
                if(c.operator_source = 'stakalytics', m.operator_method, ''), if(c.operator_source = 'stakalytics', m.operator_method, ''),
                '', ''] AS method
        WHERE label != ''
        SETTINGS join_use_nulls = 0
    ),
    entities AS (
        SELECT entity, name, kind, url
        FROM {{ index .dep "{{transformation}}" "dim_stakalytics_entity" "helpers" "from" }} FINAL
    )
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    l.role AS role,
    l.label AS label,
    multiIf(
        e.name != '' AND e.name != l.label, e.name,
        (transform(
            l.label,
            ['abyss-finance', 'bitgo', 'ebunker', 'legend', 'lighthouseteam', 'luno', 'nimbus-rc', 'nimbusteam', 'piz-42', 'tekuteam', 'token-pocket'],
            ['Abyss Finance', 'BitGo', 'Ebunker', 'Legend', 'Lighthouse team', 'Luno', 'Nimbus RC', 'Nimbus team', 'piz 42', 'Teku team', 'TokenPocket'],
            ''
        ) AS curated_name) != '', curated_name,
        e.name != '', e.name,
        l.role = 'operator_organisation' AND oe.name != '', replaceRegexpOne(oe.name, ' - [^-]+$', ''),
        l.role = 'organisation' AND a.name != '' AND lower(replaceAll(a.name, '_', '-')) != l.label, a.name,
        l.label
    ) AS display_name,
    e.kind AS kind,
    e.url AS url,
    l.source AS source,
    l.basis AS basis,
    l.method AS method,
    l.validator_count AS validator_count
FROM (
    SELECT
        role,
        label,
        topK(1)(source)[1] AS source,
        topK(1)(basis)[1] AS basis,
        topK(1)(method)[1] AS method,
        topKIf(1)(operator, operator != '')[1] AS top_operator,
        toUInt32(countIf(active)) AS validator_count
    FROM labels
    GROUP BY role, label
) AS l
GLOBAL LEFT JOIN entities AS e ON e.entity = l.label
GLOBAL LEFT JOIN entities AS oe ON oe.entity = l.top_operator
GLOBAL LEFT JOIN (
    SELECT organisation, argMin(name, length(name)) AS name
    FROM {{ index .dep "{{transformation}}" "dim_entity_alias" "helpers" "from" }} FINAL
    WHERE method = 'own'
    GROUP BY organisation
) AS a ON a.organisation = l.label
SETTINGS join_use_nulls = 0;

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
