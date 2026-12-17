---
table: int_eigenlayer_staker_event
type: incremental
interval:
  type: block
  max: 50000
limits:
  min: 17445000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - eigenlayer
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    multiIf(
        topic0 IN ('0x7cfff908a4b583f36430b25d75964c458d8ede8a99bd61be750e97ee1b2f3a96', '0x5548c837ab068cf56a2c2479df0882a4922fd203edb7517321831d95078c5f62'), 'deposit',
        topic0 = '0x4e2b791dedccd9fb30141b088cabf5c14a8912b52f59375c95c010700b8c6193', 'pod_shares_updated',
        topic0 = '0xd4def76d6d2bed6f14d5cd9af73cc2913d618d00edde42432e81c09bfe077098', 'new_total_shares',
        topic0 = '0xc3ee9f2e5fda98e8066a1f745b2df9285f416fe98cf2559cd21484b3d8743304', 'staker_delegated',
        topic0 = '0xfee30966a256b71e14bc0ebfc94315e28ef4a97a7131a9e2b7a310a73af44676', 'staker_undelegated',
        topic0 = '0xf0eddf07e6ea14f388b47e1e94a0f464ecbd9eed4171130e0fc0e99fb4030a8a', 'staker_force_undelegated',
        topic0 = '0x1ec042c965e2edd7107b51188ee0f383e22e76179041ab3a9d18ff151405166c', 'operator_shares_increased',
        'operator_shares_decreased'
    ) AS event_name,
    multiIf(
        topic0 IN ('0x7cfff908a4b583f36430b25d75964c458d8ede8a99bd61be750e97ee1b2f3a96', '0x5548c837ab068cf56a2c2479df0882a4922fd203edb7517321831d95078c5f62'),
            lower(concat('0x', substring(w0, 25))),
        -- Slashing decreases operator shares with staker address(0).
        topic0 IN ('0x1ec042c965e2edd7107b51188ee0f383e22e76179041ab3a9d18ff151405166c', '0x6909600037b75d7b4733aedd815442b5ec018a827751c832aaff64eba5d6d2dd'),
            if(w0 = repeat('0', 64), '', lower(concat('0x', substring(w0, 25)))),
        lower(concat('0x', substring(assumeNotNull(topic1), 27)))
    ) AS staker,
    multiIf(
        topic0 IN ('0xc3ee9f2e5fda98e8066a1f745b2df9285f416fe98cf2559cd21484b3d8743304', '0xfee30966a256b71e14bc0ebfc94315e28ef4a97a7131a9e2b7a310a73af44676', '0xf0eddf07e6ea14f388b47e1e94a0f464ecbd9eed4171130e0fc0e99fb4030a8a'),
            lower(concat('0x', substring(assumeNotNull(topic2), 27))),
        topic0 IN ('0x1ec042c965e2edd7107b51188ee0f383e22e76179041ab3a9d18ff151405166c', '0x6909600037b75d7b4733aedd815442b5ec018a827751c832aaff64eba5d6d2dd'),
            lower(concat('0x', substring(assumeNotNull(topic1), 27))),
        ''
    ) AS operator,
    multiIf(
        -- Deposit(address staker, IERC20 token, IStrategy strategy, uint256 shares), up to v1.0.3
        topic0 = '0x7cfff908a4b583f36430b25d75964c458d8ede8a99bd61be750e97ee1b2f3a96', lower(concat('0x', substring(w2, 25))),
        topic0 IN ('0x5548c837ab068cf56a2c2479df0882a4922fd203edb7517321831d95078c5f62', '0x1ec042c965e2edd7107b51188ee0f383e22e76179041ab3a9d18ff151405166c', '0x6909600037b75d7b4733aedd815442b5ec018a827751c832aaff64eba5d6d2dd'),
            lower(concat('0x', substring(w1, 25))),
        -- EigenLayer's placeholder strategy for native restaked ETH
        topic0 IN ('0x4e2b791dedccd9fb30141b088cabf5c14a8912b52f59375c95c010700b8c6193', '0xd4def76d6d2bed6f14d5cd9af73cc2913d618d00edde42432e81c09bfe077098'),
            '0xbeac0eeeeeeeeeeeeeeeeeeeeeeeeeeeeeebeac0',
        ''
    ) AS strategy,
    if(
        topic0 = '0x7cfff908a4b583f36430b25d75964c458d8ede8a99bd61be750e97ee1b2f3a96',
        lower(concat('0x', substring(w1, 25))),
        ''
    ) AS token,
    multiIf(
        topic0 = '0x7cfff908a4b583f36430b25d75964c458d8ede8a99bd61be750e97ee1b2f3a96', reinterpretAsInt256(reverse(unhex(w3))),
        topic0 IN ('0x5548c837ab068cf56a2c2479df0882a4922fd203edb7517321831d95078c5f62', '0x1ec042c965e2edd7107b51188ee0f383e22e76179041ab3a9d18ff151405166c', '0x6909600037b75d7b4733aedd815442b5ec018a827751c832aaff64eba5d6d2dd'),
            reinterpretAsInt256(reverse(unhex(w2))),
        topic0 IN ('0x4e2b791dedccd9fb30141b088cabf5c14a8912b52f59375c95c010700b8c6193', '0xd4def76d6d2bed6f14d5cd9af73cc2913d618d00edde42432e81c09bfe077098'),
            reinterpretAsInt256(reverse(unhex(w0))),
        toInt256(0)
    ) AS shares,
    block_number AS event_block_number,
    block_date_time AS event_date_time,
    transaction_hash,
    log_index
FROM
(
    SELECT
        l.topic0 AS topic0,
        l.topic1 AS topic1,
        l.topic2 AS topic2,
        substring(ifNull(l.data, ''), 3, 64) AS w0,
        substring(ifNull(l.data, ''), 67, 64) AS w1,
        substring(ifNull(l.data, ''), 131, 64) AS w2,
        substring(ifNull(l.data, ''), 195, 64) AS w3,
        l.block_number AS block_number,
        b.block_date_time AS block_date_time,
        l.transaction_hash AS transaction_hash,
        l.log_index AS log_index
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} AS l FINAL
    GLOBAL INNER JOIN
    (
        SELECT block_number, block_date_time
        FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
    ) AS b ON l.block_number = b.block_number
    WHERE l.block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND l.meta_network_name = '{{ .env.NETWORK }}'
        AND (
            -- StrategyManager: Deposit, before and after the slashing upgrade
            (l.address = '0x858646372cc42e1a627fce94aa7a7033e7cf075a' AND l.topic0 IN (
                '0x7cfff908a4b583f36430b25d75964c458d8ede8a99bd61be750e97ee1b2f3a96',
                '0x5548c837ab068cf56a2c2479df0882a4922fd203edb7517321831d95078c5f62'
            ))
            -- EigenPodManager: PodSharesUpdated, NewTotalShares
            OR (l.address = '0x91e677b07f7af907ec9a428aafa9fc14a0d3a338' AND l.topic0 IN (
                '0x4e2b791dedccd9fb30141b088cabf5c14a8912b52f59375c95c010700b8c6193',
                '0xd4def76d6d2bed6f14d5cd9af73cc2913d618d00edde42432e81c09bfe077098'
            ))
            -- DelegationManager: StakerDelegated, StakerUndelegated, StakerForceUndelegated, OperatorSharesIncreased, OperatorSharesDecreased
            OR (l.address = '0x39053d51b77dc0d36036fc1fcc8cb819df8ef37a' AND l.topic0 IN (
                '0xc3ee9f2e5fda98e8066a1f745b2df9285f416fe98cf2559cd21484b3d8743304',
                '0xfee30966a256b71e14bc0ebfc94315e28ef4a97a7131a9e2b7a310a73af44676',
                '0xf0eddf07e6ea14f388b47e1e94a0f464ecbd9eed4171130e0fc0e99fb4030a8a',
                '0x1ec042c965e2edd7107b51188ee0f383e22e76179041ab3a9d18ff151405166c',
                '0x6909600037b75d7b4733aedd815442b5ec018a827751c832aaff64eba5d6d2dd'
            ))
        )
);
