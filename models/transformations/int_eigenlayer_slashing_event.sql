---
table: int_eigenlayer_slashing_event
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
        topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5', 'operator_slashed',
        topic0 = '0xdd611f4ef63f4385f1756c86ce1f1f389a9013ba6fa07daba8528291bc2d3c30', 'operator_shares_slashed',
        topic0 = '0xb160ab8589bf47dc04ea11b50d46678d21590cea2ed3e454e7bd3e41510f98cf', 'beacon_chain_slashing_factor_decreased',
        topic0 = '0x5f5209798bbac45a16d2dc3bc67319fab26ee00153916d6f07b69f8a134a1e8b', 'burn_or_redistributable_shares_increased',
        topic0 = '0xe6413aa0c789e437b0a06bf64b20926584f066c79a2d8b80a759c85472f7b0af', 'burn_or_redistributable_shares_decreased',
        topic0 = '0x1ed04b7fd262c0d9e50fa02957f32a81a151f03baaa367faeedc7521b001c4a4', 'burnable_eth_shares_increased',
        'burnable_shares_decreased'
    ) AS event_name,
    multiIf(
        topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5', lower(concat('0x', substring(w0, 25))),
        topic0 = '0xdd611f4ef63f4385f1756c86ce1f1f389a9013ba6fa07daba8528291bc2d3c30', lower(concat('0x', substring(assumeNotNull(topic1), 27))),
        ''
    ) AS operator,
    if(
        topic0 = '0xb160ab8589bf47dc04ea11b50d46678d21590cea2ed3e454e7bd3e41510f98cf',
        lower(concat('0x', substring(w0, 25))),
        ''
    ) AS staker,
    multiIf(
        topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5', lower(concat('0x', substring(w1, 25))),
        topic0 IN ('0x5f5209798bbac45a16d2dc3bc67319fab26ee00153916d6f07b69f8a134a1e8b', '0xe6413aa0c789e437b0a06bf64b20926584f066c79a2d8b80a759c85472f7b0af'),
            lower(concat('0x', substring(w0, 25))),
        ''
    ) AS avs,
    CAST(multiIf(
        topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5', toUInt32(reinterpretAsUInt256(reverse(unhex(w2)))),
        topic0 IN ('0x5f5209798bbac45a16d2dc3bc67319fab26ee00153916d6f07b69f8a134a1e8b', '0xe6413aa0c789e437b0a06bf64b20926584f066c79a2d8b80a759c85472f7b0af'),
            toUInt32(reinterpretAsUInt256(reverse(unhex(w1)))),
        NULL
    ), 'Nullable(UInt32)') AS operator_set_id,
    CAST(if(
        topic0 IN ('0x5f5209798bbac45a16d2dc3bc67319fab26ee00153916d6f07b69f8a134a1e8b', '0xe6413aa0c789e437b0a06bf64b20926584f066c79a2d8b80a759c85472f7b0af'),
        toUInt64(reinterpretAsUInt256(reverse(unhex(w2)))),
        NULL
    ), 'Nullable(UInt64)') AS slash_id,
    multiIf(
        topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5' AND slashed_strategy_count > 0,
            lower(concat('0x', substring(hex, 1 + 64 * (strategies_at + 1 + slashed_strategy_position) + 24, 40))),
        -- EigenLayer's placeholder strategy for native restaked ETH
        topic0 = '0x1ed04b7fd262c0d9e50fa02957f32a81a151f03baaa367faeedc7521b001c4a4', '0xbeac0eeeeeeeeeeeeeeeeeeeeeeeeeeeeeebeac0',
        topic0 IN ('0xdd611f4ef63f4385f1756c86ce1f1f389a9013ba6fa07daba8528291bc2d3c30', '0xd9d082c3ec4f3a3ffa55c324939a06407f5fbcb87d5e0ce3b9508c92c84ed839'),
            lower(concat('0x', substring(w0, 25))),
        topic0 IN ('0x5f5209798bbac45a16d2dc3bc67319fab26ee00153916d6f07b69f8a134a1e8b', '0xe6413aa0c789e437b0a06bf64b20926584f066c79a2d8b80a759c85472f7b0af'),
            lower(concat('0x', substring(w3, 25))),
        ''
    ) AS strategy,
    CAST(if(
        topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5' AND slashed_strategy_count > 0,
        reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * (wad_slashed_at + 1 + slashed_strategy_position), 64)))),
        NULL
    ), 'Nullable(UInt256)') AS wad_slashed,
    CAST(multiIf(
        topic0 IN ('0xdd611f4ef63f4385f1756c86ce1f1f389a9013ba6fa07daba8528291bc2d3c30', '0xd9d082c3ec4f3a3ffa55c324939a06407f5fbcb87d5e0ce3b9508c92c84ed839'), reinterpretAsUInt256(reverse(unhex(w1))),
        topic0 IN ('0x5f5209798bbac45a16d2dc3bc67319fab26ee00153916d6f07b69f8a134a1e8b', '0xe6413aa0c789e437b0a06bf64b20926584f066c79a2d8b80a759c85472f7b0af'), reinterpretAsUInt256(reverse(unhex(w4))),
        topic0 = '0x1ed04b7fd262c0d9e50fa02957f32a81a151f03baaa367faeedc7521b001c4a4', reinterpretAsUInt256(reverse(unhex(w0))),
        NULL
    ), 'Nullable(UInt256)') AS shares,
    CAST(if(
        topic0 = '0xb160ab8589bf47dc04ea11b50d46678d21590cea2ed3e454e7bd3e41510f98cf',
        toUInt64(reinterpretAsUInt256(reverse(unhex(w1)))),
        NULL
    ), 'Nullable(UInt64)') AS slashing_factor_before,
    CAST(if(
        topic0 = '0xb160ab8589bf47dc04ea11b50d46678d21590cea2ed3e454e7bd3e41510f98cf',
        toUInt64(reinterpretAsUInt256(reverse(unhex(w2)))),
        NULL
    ), 'Nullable(UInt64)') AS slashing_factor_after,
    if(
        topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5',
        toValidUTF8(substring(
            unhex(substring(hex, 1 + 64 * (description_at + 1))),
            1,
            toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * description_at, 64)))))
        )),
        ''
    ) AS description,
    block_number AS event_block_number,
    block_date_time AS event_date_time,
    transaction_hash,
    log_index
FROM
(
    SELECT
        l.topic0 AS topic0,
        l.topic1 AS topic1,
        substring(ifNull(l.data, ''), 3) AS hex,
        substring(hex, 1, 64) AS w0,
        substring(hex, 65, 64) AS w1,
        substring(hex, 129, 64) AS w2,
        substring(hex, 193, 64) AS w3,
        substring(hex, 257, 64) AS w4,
        substring(hex, 321, 64) AS w5,
        -- OperatorSlashed(address operator, OperatorSet operatorSet, IStrategy[] strategies, uint256[] wadSlashed, string description)
        -- stores its arrays and string behind offsets.
        if(l.topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5', intDiv(toUInt64(reinterpretAsUInt256(reverse(unhex(w3)))), 32), 0) AS strategies_at,
        if(l.topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5', intDiv(toUInt64(reinterpretAsUInt256(reverse(unhex(w4)))), 32), 0) AS wad_slashed_at,
        if(l.topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5', intDiv(toUInt64(reinterpretAsUInt256(reverse(unhex(w5)))), 32), 0) AS description_at,
        if(l.topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5', toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * strategies_at, 64))))), 0) AS slashed_strategy_count,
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
            -- AllocationManager: OperatorSlashed
            (l.address = '0x948a420b8cc1d6bfd0b6087c2e7c344a2cd0bc39' AND l.topic0 = '0x80969ad29428d6797ee7aad084f9e4a42a82fc506dcd2ca3b6fb431f85ccebe5')
            -- DelegationManager: OperatorSharesSlashed
            OR (l.address = '0x39053d51b77dc0d36036fc1fcc8cb819df8ef37a' AND l.topic0 = '0xdd611f4ef63f4385f1756c86ce1f1f389a9013ba6fa07daba8528291bc2d3c30')
            -- EigenPodManager: BeaconChainSlashingFactorDecreased, BurnableETHSharesIncreased
            OR (l.address = '0x91e677b07f7af907ec9a428aafa9fc14a0d3a338' AND l.topic0 IN (
                '0xb160ab8589bf47dc04ea11b50d46678d21590cea2ed3e454e7bd3e41510f98cf',
                '0x1ed04b7fd262c0d9e50fa02957f32a81a151f03baaa367faeedc7521b001c4a4'
            ))
            -- StrategyManager: BurnOrRedistributableSharesIncreased, BurnOrRedistributableSharesDecreased, BurnableSharesDecreased
            OR (l.address = '0x858646372cc42e1a627fce94aa7a7033e7cf075a' AND l.topic0 IN (
                '0x5f5209798bbac45a16d2dc3bc67319fab26ee00153916d6f07b69f8a134a1e8b',
                '0xe6413aa0c789e437b0a06bf64b20926584f066c79a2d8b80a759c85472f7b0af',
                '0xd9d082c3ec4f3a3ffa55c324939a06407f5fbcb87d5e0ce3b9508c92c84ed839'
            ))
        )
)
-- OperatorSlashed carries one wadSlashed per strategy, so it becomes one row per strategy, or one row without a strategy when it lists none.
ARRAY JOIN range(greatest(slashed_strategy_count, 1)) AS slashed_strategy_position;
