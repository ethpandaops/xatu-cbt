---
table: int_eigenlayer_withdrawal
type: incremental
interval:
  type: block
  max: 50000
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
WITH
logs AS (
    SELECT
        l.address AS address,
        l.topic0 AS topic0,
        l.topic1 AS topic1,
        l.topic2 AS topic2,
        substring(ifNull(l.data, ''), 3) AS hex,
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
            -- StrategyManager before M2: ShareWithdrawalQueued, WithdrawalQueued, WithdrawalCompleted
            (l.address = '0x858646372cc42e1a627fce94aa7a7033e7cf075a' AND l.topic0 IN (
                '0xcf1c2370141bbd0a6d971beb0e3a2455f24d6e773ddc20ccc1c4e32f3dd9f9f7',
                '0x32cf9fc97155f52860a59a99879a2e89c1e53f28126a9ab6a2ff29344299e674',
                '0xe7eb0ca11b83744ece3d78e9be01b913425fbae70c32ce27726d0ecde92ef8d2'
            ))
            -- DelegationManager from M2: WithdrawalQueued, WithdrawalCompleted, WithdrawalMigrated,
            -- and from the slashing upgrade SlashingWithdrawalQueued, SlashingWithdrawalCompleted
            OR (l.address = '0x39053d51b77dc0d36036fc1fcc8cb819df8ef37a' AND l.topic0 IN (
                '0x9009ab153e8014fbfb02f2217f5cde7aa7f9ad734ae85ca3ee3f4ca2fdd499f9',
                '0xc97098c2f658800b4df29001527f7324bcdffcf6e8751a699ab920a1eced5b1d',
                '0xdc00758b65eef71dc3780c04ebe36cab6bdb266c3a698187e29e0f0dca012630',
                '0x26b2aae26516e8719ef50ea2f6831a2efbd4e37dccdf0f6936b27bc08e793e30',
                '0x1f40400889274ed07b24845e5054a87a0cab969eb1277aafe61ae352e7c32a00'
            ))
        )
),
strategy_manager_shares AS (
    SELECT
        transaction_hash,
        lower(concat('0x', substring(hex, 25, 40))) AS staker,
        reinterpretAsUInt256(reverse(unhex(substring(hex, 65, 64)))) AS nonce,
        arrayMap(x -> x.2, arraySort(x -> x.1, groupArray((log_index, lower(concat('0x', substring(hex, 153, 40))))))) AS strategies,
        arrayMap(x -> x.2, arraySort(x -> x.1, groupArray((log_index, reinterpretAsUInt256(reverse(unhex(substring(hex, 193, 64)))))))) AS shares
    FROM logs
    WHERE topic0 = '0xcf1c2370141bbd0a6d971beb0e3a2455f24d6e773ddc20ccc1c4e32f3dd9f9f7'
    GROUP BY transaction_hash, staker, nonce
),
strategy_manager_queued AS (
    SELECT
        'withdrawal_queued' AS event_name,
        'strategy_manager' AS contract_name,
        lower(concat('0x', substring(q.hex, 257, 64))) AS withdrawal_root,
        '' AS old_withdrawal_root,
        lower(concat('0x', substring(q.hex, 25, 40))) AS staker,
        lower(concat('0x', substring(q.hex, 217, 40))) AS delegated_to,
        lower(concat('0x', substring(q.hex, 153, 40))) AS withdrawer,
        toUInt64(reinterpretAsUInt256(reverse(unhex(substring(q.hex, 65, 64))))) AS nonce,
        CAST(NULL, 'Nullable(UInt32)') AS start_block,
        s.strategies AS strategies,
        s.shares AS shares,
        CAST([], 'Array(UInt256)') AS shares_to_withdraw,
        q.block_number AS block_number,
        q.block_date_time AS block_date_time,
        q.transaction_hash AS transaction_hash,
        q.log_index AS log_index
    FROM logs AS q
    GLOBAL LEFT JOIN strategy_manager_shares AS s
        ON q.transaction_hash = s.transaction_hash
        AND lower(concat('0x', substring(q.hex, 25, 40))) = s.staker
        AND reinterpretAsUInt256(reverse(unhex(substring(q.hex, 65, 64)))) = s.nonce
    WHERE q.topic0 = '0x32cf9fc97155f52860a59a99879a2e89c1e53f28126a9ab6a2ff29344299e674'
),
-- WithdrawalQueued(bytes32 withdrawalRoot, Withdrawal withdrawal) and
-- SlashingWithdrawalQueued(bytes32 withdrawalRoot, Withdrawal withdrawal, uint256[] sharesToWithdraw),
-- where Withdrawal is (staker, delegatedTo, withdrawer, nonce, startBlock, strategies[], shares[]).
-- The struct holds dynamic arrays, so the ABI stores it behind an offset.
delegation_manager_queued_words AS (
    SELECT
        *,
        intDiv(toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 65, 64))))), 32) AS t,
        t + intDiv(toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * (t + 5), 64))))), 32) AS strategies_at,
        t + intDiv(toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * (t + 6), 64))))), 32) AS shares_at,
        if(
            topic0 = '0x26b2aae26516e8719ef50ea2f6831a2efbd4e37dccdf0f6936b27bc08e793e30',
            intDiv(toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 129, 64))))), 32),
            0
        ) AS shares_to_withdraw_at
    FROM logs
    WHERE topic0 IN (
        '0x9009ab153e8014fbfb02f2217f5cde7aa7f9ad734ae85ca3ee3f4ca2fdd499f9',
        '0x26b2aae26516e8719ef50ea2f6831a2efbd4e37dccdf0f6936b27bc08e793e30'
    )
),
delegation_manager_queued AS (
    SELECT
        if(topic0 = '0x26b2aae26516e8719ef50ea2f6831a2efbd4e37dccdf0f6936b27bc08e793e30', 'slashing_withdrawal_queued', 'withdrawal_queued') AS event_name,
        'delegation_manager' AS contract_name,
        lower(concat('0x', substring(hex, 1, 64))) AS withdrawal_root,
        '' AS old_withdrawal_root,
        lower(concat('0x', substring(hex, 1 + 64 * t + 24, 40))) AS staker,
        lower(concat('0x', substring(hex, 1 + 64 * (t + 1) + 24, 40))) AS delegated_to,
        lower(concat('0x', substring(hex, 1 + 64 * (t + 2) + 24, 40))) AS withdrawer,
        toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * (t + 3), 64))))) AS nonce,
        CAST(toUInt32(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * (t + 4), 64))))), 'Nullable(UInt32)') AS start_block,
        arrayMap(
            i -> lower(concat('0x', substring(hex, 1 + 64 * (strategies_at + 1 + i) + 24, 40))),
            range(toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * strategies_at, 64))))))
        ) AS strategies,
        arrayMap(
            i -> reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * (shares_at + 1 + i), 64)))),
            range(toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * shares_at, 64))))))
        ) AS shares,
        if(
            shares_to_withdraw_at = 0,
            CAST([], 'Array(UInt256)'),
            arrayMap(
                i -> reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * (shares_to_withdraw_at + 1 + i), 64)))),
                range(toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1 + 64 * shares_to_withdraw_at, 64))))))
            )
        ) AS shares_to_withdraw,
        block_number,
        block_date_time,
        transaction_hash,
        log_index
    FROM delegation_manager_queued_words
),
other_events AS (
    SELECT
        multiIf(
            topic0 = '0xe7eb0ca11b83744ece3d78e9be01b913425fbae70c32ce27726d0ecde92ef8d2', 'withdrawal_completed',
            topic0 = '0xc97098c2f658800b4df29001527f7324bcdffcf6e8751a699ab920a1eced5b1d', 'withdrawal_completed',
            topic0 = '0x1f40400889274ed07b24845e5054a87a0cab969eb1277aafe61ae352e7c32a00', 'slashing_withdrawal_completed',
            'withdrawal_migrated'
        ) AS event_name,
        if(address = '0x858646372cc42e1a627fce94aa7a7033e7cf075a', 'strategy_manager', 'delegation_manager') AS contract_name,
        multiIf(
            -- WithdrawalCompleted(address indexed depositor, uint96 nonce, address indexed withdrawer, bytes32 withdrawalRoot)
            topic0 = '0xe7eb0ca11b83744ece3d78e9be01b913425fbae70c32ce27726d0ecde92ef8d2', lower(concat('0x', substring(hex, 65, 64))),
            -- WithdrawalMigrated(bytes32 oldWithdrawalRoot, bytes32 newWithdrawalRoot)
            topic0 = '0xdc00758b65eef71dc3780c04ebe36cab6bdb266c3a698187e29e0f0dca012630', lower(concat('0x', substring(hex, 65, 64))),
            lower(concat('0x', substring(hex, 1, 64)))
        ) AS withdrawal_root,
        if(
            topic0 = '0xdc00758b65eef71dc3780c04ebe36cab6bdb266c3a698187e29e0f0dca012630',
            lower(concat('0x', substring(hex, 1, 64))),
            ''
        ) AS old_withdrawal_root,
        if(
            topic0 = '0xe7eb0ca11b83744ece3d78e9be01b913425fbae70c32ce27726d0ecde92ef8d2',
            lower(concat('0x', substring(assumeNotNull(topic1), 27))),
            ''
        ) AS staker,
        '' AS delegated_to,
        if(
            topic0 = '0xe7eb0ca11b83744ece3d78e9be01b913425fbae70c32ce27726d0ecde92ef8d2',
            lower(concat('0x', substring(assumeNotNull(topic2), 27))),
            ''
        ) AS withdrawer,
        if(
            topic0 = '0xe7eb0ca11b83744ece3d78e9be01b913425fbae70c32ce27726d0ecde92ef8d2',
            toUInt64(reinterpretAsUInt256(reverse(unhex(substring(hex, 1, 64))))),
            toUInt64(0)
        ) AS nonce,
        CAST(NULL, 'Nullable(UInt32)') AS start_block,
        CAST([], 'Array(String)') AS strategies,
        CAST([], 'Array(UInt256)') AS shares,
        CAST([], 'Array(UInt256)') AS shares_to_withdraw,
        block_number,
        block_date_time,
        transaction_hash,
        log_index
    FROM logs
    WHERE topic0 IN (
        '0xe7eb0ca11b83744ece3d78e9be01b913425fbae70c32ce27726d0ecde92ef8d2',
        '0xc97098c2f658800b4df29001527f7324bcdffcf6e8751a699ab920a1eced5b1d',
        '0x1f40400889274ed07b24845e5054a87a0cab969eb1277aafe61ae352e7c32a00',
        '0xdc00758b65eef71dc3780c04ebe36cab6bdb266c3a698187e29e0f0dca012630'
    )
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    event_name,
    contract_name,
    withdrawal_root,
    old_withdrawal_root,
    staker,
    delegated_to,
    withdrawer,
    nonce,
    start_block,
    strategies,
    shares,
    shares_to_withdraw,
    block_number AS event_block_number,
    block_date_time AS event_date_time,
    transaction_hash,
    log_index
FROM (
    SELECT * FROM strategy_manager_queued
    UNION ALL
    SELECT * FROM delegation_manager_queued
    UNION ALL
    SELECT * FROM other_events
);
