---
table: int_etherfi_withdrawal_event
type: incremental
interval:
  type: block
  max: 50000
fill:
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - etherfi
  - staking
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_traces"
  - "{{external}}.canonical_execution_block"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH logs AS (
    SELECT
        block_number,
        transaction_hash,
        log_index,
        address,
        topic0,
        topic1,
        topic2,
        assumeNotNull(data) AS d
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND (
            (address = '0x7d5706f6ef3f89b3951e23e557cdfbc3239d4e2c' AND topic0 IN (
                '0x52ec6b5a2ebc56de823b66702bbb52ae3c6c2859f806c7628c374f32147b5940',
                '0xe8c5062a529781e00d69c769270eb1f1ae6feb921aa80d238bb7b4b919b1ab22',
                '0x4ed779dfda2dd4cb90349b61fba6c125f68e3246023e6109203ddfa8db61ce05',
                '0x31712d805743a128cf0ab8cdf453da51797d2e6f674bd1e5d77d92e1518e4921',
                '0xd1438bf0c355cea90a9b9659e0a0455232d0e6da85797802b4c73778f1e35f13',
                '0x785e8e7d6014e174f050f6e4499adea51c4595e705b1b71f79a290d87a055fb4',
                '0x8f13b46229b7bc68329da7a7aec3a926547f0cbb2e5379d36e1310e81052b8f6'
            ))
            OR (address = '0x35e7d6fef6f72add3c3e39dec6d9ccc29e3345fa' AND topic0 IN (
                '0x615cd1d10af2a795928a8c024915afa7a5f55a75649c20c229927b7324d583fb',
                '0xea76945910833f2b555afc61af3d06074e7852b48692257f97679d06125fe599',
                '0x332728ddcc0f3fec463b84f56fa3120c3725819441c4e321bf5b806d0d0527c9',
                '0x7833ee1be0fef5e5f928a052b3365c855063b62f32bf65c99a01cfe85ddddac7',
                '0x56a832ab5a64b5938dccf176b62c4567a47582d407b27ac2cc66f136747244c6'
            ))
            OR (address = '0xdadef1ffbfeaab4f68a9fd181395f68b4e4e7ae0' AND topic0 IN (
                '0x484c40561359f3e3b8be9101897f8680aa82fbe1df9fd9038e0dbc6284032646',
                '0xc733e5de6c9a33d3ad4494396148842e6b8788ce5161d4d96ff548de6019fc60'
            ))
            OR (address = '0x308861a430be4cce5502d0a12724771fc6daf216'
                AND topic0 = '0x9b1bfa7fa9ee420a16e124f794c35ac9f90472acc99140eb2f6447c714cad8eb')
            OR (address = '0x0ef8fa4760db8f5cd4d993f3e3416f30f942d705'
                AND topic0 = '0x997abd9d07db6cb25b8542e4fe05ddc887fc249d15d5ec7e3089ff385012bd2f')
        )
        AND topic1 IS NOT NULL
),
events AS (
    SELECT
        multiIf(
            topic0 IN ('0x52ec6b5a2ebc56de823b66702bbb52ae3c6c2859f806c7628c374f32147b5940', '0xe8c5062a529781e00d69c769270eb1f1ae6feb921aa80d238bb7b4b919b1ab22', '0x615cd1d10af2a795928a8c024915afa7a5f55a75649c20c229927b7324d583fb'), 'requested',
            topic0 = '0xea76945910833f2b555afc61af3d06074e7852b48692257f97679d06125fe599', 'finalized',
            topic0 IN ('0x4ed779dfda2dd4cb90349b61fba6c125f68e3246023e6109203ddfa8db61ce05', '0x31712d805743a128cf0ab8cdf453da51797d2e6f674bd1e5d77d92e1518e4921', '0x332728ddcc0f3fec463b84f56fa3120c3725819441c4e321bf5b806d0d0527c9'), 'claimed',
            topic0 = '0x7833ee1be0fef5e5f928a052b3365c855063b62f32bf65c99a01cfe85ddddac7', 'cancelled',
            topic0 IN ('0xd1438bf0c355cea90a9b9659e0a0455232d0e6da85797802b4c73778f1e35f13', '0x56a832ab5a64b5938dccf176b62c4567a47582d407b27ac2cc66f136747244c6'), 'invalidated',
            topic0 = '0x785e8e7d6014e174f050f6e4499adea51c4595e705b1b71f79a290d87a055fb4', 'validated',
            topic0 = '0x8f13b46229b7bc68329da7a7aec3a926547f0cbb2e5379d36e1310e81052b8f6', 'seized',
            topic0 = '0x9b1bfa7fa9ee420a16e124f794c35ac9f90472acc99140eb2f6447c714cad8eb', 'withdrawn',
            'redeemed'
        ) AS event_name,
        multiIf(
            address = '0x7d5706f6ef3f89b3951e23e557cdfbc3239d4e2c', 'withdraw_request_nft',
            address = '0x35e7d6fef6f72add3c3e39dec6d9ccc29e3345fa', 'priority_queue',
            address = '0x308861a430be4cce5502d0a12724771fc6daf216', 'liquidity_pool',
            'instant_redemption'
        ) AS withdrawal_path,
        -- EtherFiRedemptionManager's upgrade at block 25533308 changed what Redeemed's third and fourth words mean
        block_number < 25533308 AS redeemed_before_upgrade,
        reinterpretAsUInt256(reverse(unhex(substring(d, 3, 64)))) AS word0,
        reinterpretAsUInt256(reverse(unhex(substring(d, 67, 64)))) AS word1,
        reinterpretAsUInt256(reverse(unhex(substring(d, 131, 64)))) AS word2,
        reinterpretAsUInt256(reverse(unhex(substring(d, 195, 64)))) AS word3,
        multiIf(
            withdrawal_path = 'withdraw_request_nft', toString(reinterpretAsUInt256(reverse(unhex(substring(topic1, 3))))),
            withdrawal_path = 'priority_queue', lower(topic1),
            ''
        ) AS request_id,
        multiIf(
            withdrawal_path = 'withdraw_request_nft' AND event_name IN ('requested', 'claimed'), lower(concat('0x', substring(d, 155, 40))),
            withdrawal_path = 'priority_queue' AND topic2 IS NOT NULL, lower(concat('0x', substring(assumeNotNull(topic2), 27))),
            withdrawal_path = 'liquidity_pool', lower(concat('0x', substring(d, 27, 40))),
            withdrawal_path = 'instant_redemption', lower(concat('0x', substring(topic1, 27))),
            ''
        ) AS account,
        if(
            event_name IN ('requested', 'finalized', 'cancelled', 'redeemed')
                OR (event_name = 'invalidated' AND withdrawal_path = 'priority_queue'),
            word0,
            toUInt256(0)
        ) AS eeth_amount_wei,
        if(
            withdrawal_path IN ('withdraw_request_nft', 'priority_queue') AND length(d) >= 130,
            word1,
            toUInt256(0)
        ) AS eeth_shares,
        multiIf(
            topic0 = '0x4ed779dfda2dd4cb90349b61fba6c125f68e3246023e6109203ddfa8db61ce05', word0 - word3,
            event_name = 'claimed', word0,
            event_name = 'withdrawn', word1,
            event_name = 'redeemed' AND redeemed_before_upgrade, word2,
            event_name = 'redeemed', word0 - word1 - word2,
            toUInt256(0)
        ) AS eth_amount_wei,
        multiIf(
            topic0 IN ('0x52ec6b5a2ebc56de823b66702bbb52ae3c6c2859f806c7628c374f32147b5940', '0x4ed779dfda2dd4cb90349b61fba6c125f68e3246023e6109203ddfa8db61ce05'), word3,
            topic0 = '0x615cd1d10af2a795928a8c024915afa7a5f55a75649c20c229927b7324d583fb' AND word0 > word2, word0 - word2,
            event_name = 'redeemed' AND redeemed_before_upgrade, word0 - word2,
            event_name = 'redeemed', word1 + word2,
            toUInt256(0)
        ) AS fee_wei,
        multiIf(
            topic0 = '0xc733e5de6c9a33d3ad4494396148842e6b8788ce5161d4d96ff548de6019fc60', lower(concat('0x', substring(d, 219, 40))),
            event_name = 'redeemed', '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee',
            ''
        ) AS output_token,
        block_number,
        transaction_hash,
        log_index
    FROM logs
    WHERE address != '0x0ef8fa4760db8f5cd4d993f3e3416f30f942d705'
),
-- WithdrawRequestNFT.finalizeRequests emits no event. EtherFiAdmin calls it while executing an oracle
-- report, and the AdminOperationsExecuted log of the same transaction shows the transaction succeeded.
nft_finalized AS (
    SELECT
        tr.block_number,
        tr.transaction_hash,
        max(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(tr.action_input), 11, 64))))) AS upper_bound,
        min(a.log_index) AS log_index
    FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }} AS tr FINAL
    GLOBAL INNER JOIN
    (
        SELECT transaction_hash, log_index
        FROM logs
        WHERE address = '0x0ef8fa4760db8f5cd4d993f3e3416f30f942d705'
    ) AS a ON tr.transaction_hash = a.transaction_hash
    WHERE tr.block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND tr.meta_network_name = '{{ .env.NETWORK }}'
        AND tr.action_from = '0x0ef8fa4760db8f5cd4d993f3e3416f30f942d705'
        AND tr.action_to = '0x7d5706f6ef3f89b3951e23e557cdfbc3239d4e2c'
        AND startsWith(assumeNotNull(tr.action_input), '0x54768571')
        AND ifNull(tr.error, '') = ''
    GROUP BY tr.block_number, tr.transaction_hash
    HAVING upper_bound > 0
),
all_events AS (
    SELECT
        event_name,
        withdrawal_path,
        request_id,
        account,
        eeth_amount_wei,
        eeth_shares,
        eth_amount_wei,
        fee_wei,
        output_token,
        block_number,
        transaction_hash,
        log_index
    FROM events

    UNION ALL

    SELECT
        'finalized' AS event_name,
        'withdraw_request_nft' AS withdrawal_path,
        toString(upper_bound) AS request_id,
        '' AS account,
        toUInt256(0) AS eeth_amount_wei,
        toUInt256(0) AS eeth_shares,
        toUInt256(0) AS eth_amount_wei,
        toUInt256(0) AS fee_wei,
        '' AS output_token,
        block_number,
        transaction_hash,
        log_index
    FROM nft_finalized
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    e.event_name,
    e.withdrawal_path,
    e.request_id,
    e.account,
    e.eeth_amount_wei,
    e.eeth_shares,
    e.eth_amount_wei,
    e.fee_wei,
    e.output_token,
    e.block_number AS event_block_number,
    b.block_date_time AS event_date_time,
    e.transaction_hash,
    e.log_index
FROM all_events AS e
GLOBAL INNER JOIN
(
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
) AS b ON e.block_number = b.block_number;
