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
-- history can sit under both. Hash-named events are mapped back to the validator index.
pod_events AS (
    SELECT
        e.pod_address AS event_pod_address,
        if(e.validator_index IS NULL, h.validator_index, assumeNotNull(e.validator_index)) AS event_validator_index,
        e.event_name AS event_name,
        e.event_date_time AS event_date_time,
        e.amount_gwei AS amount_gwei,
        e.proof_date_time AS proof_date_time,
        e.event_block_number AS event_block_number,
        e.log_index AS log_index
    FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod_event" "helpers" "from" }} AS e FINAL
    GLOBAL LEFT JOIN pubkeys AS h ON e.pubkey_hash = h.pubkey_hash
    WHERE e.event_name IN ('validator_restaked', 'validator_withdrawn', 'full_withdrawal_redeemed', 'validator_balance_updated')
        AND (e.validator_index IS NOT NULL OR h.pubkey_hash != '')
),
validator_events AS (
    SELECT
        event_pod_address,
        event_validator_index,
        maxIf(toNullable(event_date_time), event_name = 'validator_restaked') AS restaked_date_time,
        maxIf(toNullable(event_date_time), event_name IN ('validator_withdrawn', 'full_withdrawal_redeemed')) AS withdrawn_date_time,
        argMaxIf(amount_gwei, (event_block_number, log_index), event_name = 'validator_balance_updated') AS last_balance_gwei,
        argMaxIf(proof_date_time, (event_block_number, log_index), event_name = 'validator_balance_updated') AS last_balance_proof_date_time
    FROM pod_events
    GROUP BY event_pod_address, event_validator_index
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
    ve.restaked_date_time,
    ve.withdrawn_date_time,
    ve.restaked_date_time IS NOT NULL AND ifNull(ve.withdrawn_date_time < ve.restaked_date_time, true) AS is_restaked,
    ve.last_balance_gwei,
    ve.last_balance_proof_date_time
FROM validators AS v
GLOBAL LEFT JOIN validator_events AS ve ON v.pod_address = ve.event_pod_address AND v.validator_index = ve.event_validator_index;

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
