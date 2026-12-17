---
table: dim_staking_protocol_address
type: scheduled
schedule: "@every 1h"
tags:
  - staking
  - validator
dependencies:
  - "{{transformation}}.int_rocketpool_minipool"
  - "{{transformation}}.int_rocketpool_megapool"
  - "{{transformation}}.int_eigenlayer_pod"
  - "{{transformation}}.int_etherfi_node"
---
-- One branch per protocol, each listing the withdrawal credential addresses the protocol controls. An
-- EigenPod owned by another protocol's contract appears under both protocols. is_primary picks one protocol
-- per address, the owner's ahead of eigenlayer, so totals across protocols count each validator once.
-- The Lido withdrawal vault differs per network.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
pods AS (
    SELECT pod_address, argMin(pod_owner, (event_block_number, log_index)) AS pod_owner,
           min(event_block_number) AS block_number, min(event_date_time) AS date_time
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod" "helpers" "from" }} FINAL
    GROUP BY pod_address
),
etherfi_nodes AS (
    SELECT node_address, min(event_block_number) AS block_number, min(event_date_time) AS date_time
    FROM {{ index .dep "{{transformation}}" "int_etherfi_node" "helpers" "from" }} FINAL
    GROUP BY node_address
),
addresses AS (
    SELECT
        'lido' AS protocol,
        {{ if eq .env.NETWORK "mainnet" }}'0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f'{{ else if eq .env.NETWORK "hoodi" }}'0x4473dcddbf77679a643bdb654dbd86d67f8d32f2'{{ else }}''{{ end }} AS address,
        'withdrawal_vault' AS address_type,
        '' AS owner,
        CAST(NULL AS Nullable(UInt64)) AS created_block_number,
        CAST(NULL AS Nullable(DateTime)) AS created_date_time
    UNION ALL
    SELECT 'rocketpool', minipool_address, 'minipool', node_operator, toNullable(event_block_number), toNullable(event_date_time)
    FROM {{ index .dep "{{transformation}}" "int_rocketpool_minipool" "helpers" "from" }} FINAL
    WHERE event_name = 'created'
    UNION ALL
    SELECT 'rocketpool', megapool_address, 'megapool', node_operator, toNullable(created_block_number), toNullable(created_date_time)
    FROM {{ index .dep "{{transformation}}" "int_rocketpool_megapool" "helpers" "from" }} FINAL
    UNION ALL
    SELECT 'eigenlayer', pod_address, 'eigenpod', pod_owner, toNullable(block_number), toNullable(date_time)
    FROM pods
    UNION ALL
    SELECT 'etherfi', node_address, 'etherfi_node', '', toNullable(block_number), toNullable(date_time)
    FROM etherfi_nodes
    UNION ALL
    SELECT 'etherfi', p.pod_address, 'eigenpod', p.pod_owner, toNullable(p.block_number), toNullable(p.date_time)
    FROM pods AS p
    GLOBAL INNER JOIN etherfi_nodes AS n ON n.node_address = p.pod_owner
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    protocol,
    address,
    address_type,
    owner,
    row_number() OVER (PARTITION BY address ORDER BY protocol = 'eigenlayer', protocol) = 1 AS is_primary,
    created_block_number,
    created_date_time
FROM addresses
WHERE address != '';

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time != fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
-- Finish the ON CLUSTER task without waiting for every replica, so a replica that is down can't leave it stuck in the DDL queue
SETTINGS lightweight_deletes_sync = 0
{{ end }};
