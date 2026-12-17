---
table: fct_lido_validator
type: scheduled
schedule: "@every 1h"
tags:
  - validator
  - lido
dependencies:
  - "{{transformation}}.int_lido_staking_module"
  - "{{transformation}}.int_lido_signing_key"
  - "{{external}}.canonical_beacon_validators_withdrawal_credentials"
  - "{{external}}.canonical_beacon_validators_pubkeys"
---
-- The withdrawal credentials table keeps one row per credential a validator has had, so the
-- current credential is the one seen at the latest epoch. The Lido withdrawal vault differs per network.
-- A key can be added more than once, by one operator or several, and each copy removed
-- separately. A copy stays registered while it has more additions than removals, and the
-- validator belongs to the registered copy added first.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
modules AS (
    SELECT staking_module_id, module_address
    FROM {{ index .dep "{{transformation}}" "int_lido_staking_module" "helpers" "from" }} FINAL
),
registrations AS (
    SELECT
        k.pubkey AS pubkey,
        m.staking_module_id AS staking_module_id,
        k.node_operator_id AS node_operator_id,
        countIf(k.event_name = 'added') > countIf(k.event_name = 'removed') AS registered,
        minIf(k.event_block_number * 100000 + k.log_index, k.event_name = 'added') AS first_added,
        argMinIf(k.event_date_time, k.event_block_number * 100000 + k.log_index, k.event_name = 'added') AS created_date_time
    FROM {{ index .dep "{{transformation}}" "int_lido_signing_key" "helpers" "from" }} AS k FINAL
    GLOBAL INNER JOIN modules AS m ON k.module_address = m.module_address
    GROUP BY k.pubkey, m.staking_module_id, k.node_operator_id
    HAVING countIf(k.event_name = 'added') > 0
),
keys AS (
    SELECT
        pubkey,
        argMin(staking_module_id, (NOT registered, first_added)) AS staking_module_id,
        argMin(node_operator_id, (NOT registered, first_added)) AS node_operator_id,
        argMin(created_date_time, (NOT registered, first_added)) AS created_date_time,
        NOT max(registered) AS signing_key_removed
    FROM registrations
    GROUP BY pubkey
),
creds AS (
    SELECT `index` AS validator_index, argMax(withdrawal_credentials, epoch) AS withdrawal_credentials
    FROM {{ index .dep "{{external}}" "canonical_beacon_validators_withdrawal_credentials" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
    GROUP BY `index`
),
pubkeys AS (
    SELECT `index` AS validator_index, any(pubkey) AS pubkey
    FROM {{ index .dep "{{external}}" "canonical_beacon_validators_pubkeys" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
    GROUP BY `index`
),
validators AS (
    SELECT
        c.validator_index AS validator_index,
        lower(p.pubkey) AS pubkey,
        if(
            substring(c.withdrawal_credentials, 1, 4) IN ('0x01', '0x02'),
            lower(concat('0x', substring(c.withdrawal_credentials, 27))),
            NULL
        ) AS withdrawal_address,
        ifNull(withdrawal_address = {{ if eq .env.NETWORK "mainnet" }}'0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f'{{ else if eq .env.NETWORK "hoodi" }}'0x4473dcddbf77679a643bdb654dbd86d67f8d32f2'{{ else }}''{{ end }}, false) AS lido_withdrawal_credentials
    FROM creds AS c
    GLOBAL INNER JOIN pubkeys AS p ON c.validator_index = p.validator_index
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    v.validator_index,
    v.pubkey,
    v.withdrawal_address,
    v.lido_withdrawal_credentials,
    if(k.pubkey = '', NULL, k.staking_module_id) AS staking_module_id,
    if(k.pubkey = '', NULL, k.node_operator_id) AS node_operator_id,
    k.pubkey != '' AND k.signing_key_removed AS signing_key_removed,
    if(k.pubkey = '', NULL, k.created_date_time) AS created_date_time
FROM validators AS v
GLOBAL LEFT JOIN keys AS k ON v.pubkey = k.pubkey
WHERE v.lido_withdrawal_credentials OR k.pubkey != ''
SETTINGS join_use_nulls = 0;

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
