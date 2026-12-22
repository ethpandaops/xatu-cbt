---
table: fct_verifier_call_daily
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - bridge
dependencies:
  - "{{transformation}}.int_verifier_precompile_call"
  - "{{transformation}}.dim_bridge_contract"
  - "{{external}}.canonical_execution_block"
---
-- Calls into verifiers per day, named after the bridge they serve: the chain and
-- label of the first dim_bridge_contract contract on the call path, the verifier
-- first and then its callers nearest first. Rollups often reach a shared router
-- or gateway, so the same verifier can appear under several chains.
SELECT throwIf(
    (
        SELECT count()
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    ) = 0 AND '{{ .env.NETWORK }}' = 'mainnet',
    'dim_bridge_contract has no contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
(
    SELECT groupArray(tuple(address, chain, label))
    FROM (
        SELECT address, any(chain) AS chain, any(label) AS label
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        GROUP BY address
    )
) AS registry,
arrayMap(r -> r.1, registry) AS registry_addresses,
calls AS (
    SELECT
        block_number,
        verifier_address,
        arrayFirst(a -> has(registry_addresses, a), arrayConcat([verifier_address], caller_addresses)) AS bridge_address,
        gas,
        precompile_addresses,
        arrayMap(c -> toUInt64(c), precompile_call_counts) AS precompile_call_counts,
        precompile_gas
    FROM {{ index .dep "{{transformation}}" "int_verifier_precompile_call" "helpers" "from" }} FINAL
),
blocks AS (
    SELECT block_number, toDate(block_date_time) AS day
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND block_number >= (SELECT min(block_number) FROM calls)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    b.day AS day_start_date,
    c.verifier_address AS verifier_address,
    if(c.bridge_address = '', '', registry[indexOf(registry_addresses, c.bridge_address)].2) AS chain,
    if(c.bridge_address = '', '', registry[indexOf(registry_addresses, c.bridge_address)].3) AS label,
    count() AS call_count,
    sum(c.gas) AS gas,
    sumMap(c.precompile_addresses, c.precompile_call_counts).1 AS precompile_addresses,
    sumMap(c.precompile_addresses, c.precompile_call_counts).2 AS precompile_call_counts,
    sumMap(c.precompile_addresses, c.precompile_gas).2 AS precompile_gas
FROM calls AS c
GLOBAL INNER JOIN blocks AS b ON b.block_number = c.block_number
GROUP BY day_start_date, verifier_address, chain, label;

DELETE FROM
  `{{ .self.database }}`.`{{ .self.table }}{{ if .clickhouse.cluster }}{{ .clickhouse.local_suffix }}{{ end }}`
{{ if .clickhouse.cluster }}
  ON CLUSTER '{{ .clickhouse.cluster }}'
{{ end }}
WHERE updated_date_time < fromUnixTimestamp({{ .task.start }})
{{ if .clickhouse.cluster }}
SETTINGS lightweight_deletes_sync = 0
{{ end }};
