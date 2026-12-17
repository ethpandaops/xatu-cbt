---
table: fct_eigenlayer_validator
type: scheduled
schedule: "@every 1h"
tags:
  - validator
  - eigenlayer
dependencies:
  - "{{transformation}}.int_eigenlayer_pod"
  - "{{transformation}}.int_eigenlayer_pod_event"
  - "{{transformation}}.int_eigenlayer_staker_event"
  - "{{external}}.canonical_beacon_validators_withdrawal_credentials"
  - "{{external}}.canonical_beacon_validators_pubkeys"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
pods AS (
    SELECT pod_address, pod_owner, event_date_time AS pod_created_date_time
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod" "helpers" "from" }} FINAL
),
-- A validator keeps its withdrawal address when it moves from 0x01 to 0x02 credentials, so take its latest.
creds AS (
    SELECT
        `index` AS validator_index,
        argMax(withdrawal_credentials, epoch) AS credentials
    FROM {{ index .dep "{{external}}" "canonical_beacon_validators_withdrawal_credentials" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND substring(withdrawal_credentials, 1, 4) IN ('0x01', '0x02')
        AND lower(concat('0x', substring(withdrawal_credentials, 27))) GLOBAL IN (SELECT pod_address FROM pods)
    GROUP BY `index`
),
pubkeys AS (
    SELECT
        `index` AS validator_index,
        any(pubkey) AS validator_pubkey,
        -- Pods name validators by sha256(pubkey ++ bytes16(0)) from v1.6.0 on.
        lower(concat('0x', hex(SHA256(concat(unhex(substring(validator_pubkey, 3)), unhex(repeat('00', 16))))))) AS pubkey_hash
    FROM {{ index .dep "{{external}}" "canonical_beacon_validators_pubkeys" "helpers" "from" }} FINAL
    WHERE meta_network_name = '{{ .env.NETWORK }}'
        AND `index` GLOBAL IN (SELECT validator_index FROM creds)
    GROUP BY `index`
),
-- Pods name validators by index up to v1.5.0 and by pubkey hash afterwards, so a validator's
-- history can sit under both. Events named by hash are the later ones.
events_by_index AS (
    SELECT
        pod_address,
        assumeNotNull(validator_index) AS validator_index,
        maxIf(toNullable(event_date_time), event_name = 'validator_restaked') AS restaked_date_time,
        maxIf(toNullable(event_date_time), event_name IN ('validator_withdrawn', 'full_withdrawal_redeemed')) AS withdrawn_date_time,
        argMaxIf(amount_gwei, (event_block_number, log_index), event_name = 'validator_balance_updated') AS last_balance_gwei,
        argMaxIf(proof_date_time, (event_block_number, log_index), event_name = 'validator_balance_updated') AS last_balance_proof_date_time
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod_event" "helpers" "from" }} FINAL
    WHERE validator_index IS NOT NULL
        AND event_name IN ('validator_restaked', 'validator_withdrawn', 'full_withdrawal_redeemed', 'validator_balance_updated')
    GROUP BY pod_address, validator_index
),
events_by_hash AS (
    SELECT
        pod_address,
        pubkey_hash,
        maxIf(toNullable(event_date_time), event_name = 'validator_restaked') AS restaked_date_time,
        maxIf(toNullable(event_date_time), event_name = 'validator_withdrawn') AS withdrawn_date_time,
        argMaxIf(amount_gwei, (event_block_number, log_index), event_name = 'validator_balance_updated') AS last_balance_gwei,
        argMaxIf(proof_date_time, (event_block_number, log_index), event_name = 'validator_balance_updated') AS last_balance_proof_date_time
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod_event" "helpers" "from" }} FINAL
    WHERE validator_index IS NULL
        AND pubkey_hash != ''
        AND event_name IN ('validator_restaked', 'validator_withdrawn', 'validator_balance_updated')
    GROUP BY pod_address, pubkey_hash
),
delegation AS (
    SELECT
        staker,
        argMax(if(event_name = 'staker_delegated', operator, ''), (event_block_number, log_index)) AS operator
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_staker_event" "helpers" "from" }} FINAL
    WHERE event_name IN ('staker_delegated', 'staker_undelegated', 'staker_force_undelegated')
    GROUP BY staker
),
validators AS (
    SELECT
        c.validator_index AS validator_index,
        pk.validator_pubkey AS pubkey,
        pk.pubkey_hash AS pubkey_hash,
        c.credentials AS withdrawal_credentials,
        p.pod_address AS pod_address,
        p.pod_owner AS pod_owner,
        p.pod_created_date_time AS pod_created_date_time,
        d.operator AS operator
    FROM creds AS c
    GLOBAL INNER JOIN pods AS p ON lower(concat('0x', substring(c.credentials, 27))) = p.pod_address
    GLOBAL LEFT JOIN pubkeys AS pk ON c.validator_index = pk.validator_index
    GLOBAL LEFT JOIN delegation AS d ON p.pod_owner = d.staker
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    v.validator_index,
    v.pubkey,
    v.pubkey_hash,
    v.withdrawal_credentials,
    v.pod_address,
    v.pod_owner,
    v.pod_created_date_time,
    v.operator,
    coalesce(h.restaked_date_time, i.restaked_date_time) AS restaked_date_time,
    coalesce(h.withdrawn_date_time, i.withdrawn_date_time) AS withdrawn_date_time,
    coalesce(h.restaked_date_time, i.restaked_date_time) IS NOT NULL
        AND ifNull(coalesce(h.withdrawn_date_time, i.withdrawn_date_time) < coalesce(h.restaked_date_time, i.restaked_date_time), true) AS is_restaked,
    coalesce(h.last_balance_gwei, i.last_balance_gwei) AS last_balance_gwei,
    coalesce(h.last_balance_proof_date_time, i.last_balance_proof_date_time) AS last_balance_proof_date_time
FROM validators AS v
GLOBAL LEFT JOIN events_by_index AS i ON v.pod_address = i.pod_address AND v.validator_index = i.validator_index
GLOBAL LEFT JOIN events_by_hash AS h ON v.pod_address = h.pod_address AND v.pubkey_hash = h.pubkey_hash;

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
