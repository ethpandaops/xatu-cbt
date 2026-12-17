---
table: int_eigenlayer_pod_event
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
  - "{{transformation}}.int_eigenlayer_pod"
---
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    e.event_name,
    e.pod_address,
    e.validator_index,
    e.pubkey,
    if(e.pubkey != '', lower(concat('0x', hex(SHA256(concat(unhex(substring(e.pubkey, 3)), unhex(repeat('00', 16))))))), e.pubkey_hash) AS pubkey_hash,
    e.target_pubkey_hash,
    e.proof_date_time,
    e.amount_gwei,
    e.amount_wei,
    e.recipient,
    e.validator_count,
    e.event_block_number,
    b.block_date_time AS event_date_time,
    e.transaction_hash,
    e.log_index
FROM
(
    SELECT
        topic0,
        multiIf(
            topic0 IN ('0x606865b7934a25d4aed43f6cdb426403353fa4b3009c4d228407474581b01e23', '0xa01003766d3cd97cf2ade5429690bf5d206be7fb01ef9d3a0089ecf67bc11219'), 'eigen_pod_staked',
            topic0 = '0xca8dfc8c5e0a67a74501c072a3325f685259bebbae7cfd230ab85198a78b70cd', 'restaking_activated',
            topic0 IN ('0x2d0800bbc377ea54a08c5db6a87aafff5e3e9c8fead0eda110e40e0c10441449', '0x101790c2993f6a4d962bd17c786126823ba1c4cf04ff4cccb2659d50fb20aee8'), 'validator_restaked',
            topic0 IN ('0x0e5fac175b83177cc047381e030d8fb3b42b37bd1c025e22c280facad62c32df', '0xcdae700d7241bc027168c53cf6f889763b0a2c88a65d77fc13a8a9fef0d8605f'), 'validator_balance_updated',
            topic0 = '0xb76a93bb649ece524688f1a01d184e0bbebcda58eae80c28a898bec3fb5a0963', 'full_withdrawal_redeemed',
            topic0 = '0x8a7335714231dbd551aaba6314f4a97a14c201e53a3e25e1140325cdf67d7a4e', 'partial_withdrawal_redeemed',
            topic0 = '0x8947fd2ce07ef9cc302c4e8f0461015615d91ce851564839e91cc804c2f49d8e', 'restaked_beacon_chain_eth_withdrawn',
            topic0 = '0x6fdd3dbdb173299608c0aa9f368735857c8842b581f8389238bf05bd04b3bf49', 'non_beacon_chain_eth_received',
            topic0 = '0x575796133bbed337e5b39aa49a30dc2556a91e0c6c2af4b7b886ae77ebef1076', 'checkpoint_created',
            topic0 = '0x525408c201bc1576eb44116f6478f1c2a54775b19a043bcfdc708364f74f8e44', 'checkpoint_finalized',
            topic0 IN ('0xa91c59033c3423e18b54d0acecebb4972f9ea95aedf5f4cae3b677b02eaf3a3f', '0xe4866335761a51dcaff766448ab0af6064291ee5dc94e68492bb9cd757c1e350'), 'validator_checkpointed',
            topic0 IN ('0x2a02361ffa66cf2c2da4682c2355a6adcaa9f6c227b6e6563e68480f9587626a', '0x5ce0aa04ae51d52da6e680fbe0336d2e2432f7c3dc2d4f3193204c57b9072107'), 'validator_withdrawn',
            topic0 = '0xc97b965b92ae7fd20095fe8eb7b99f81f95f8c4adffb22a19116d8eb2846b016', 'switch_to_compounding_requested',
            topic0 = '0x42f9c9db2ca443e9ec62f4588bd0c9b241065c02c2a8001ac164ae1282dc7b94', 'consolidation_requested',
            topic0 = '0x60d8ca014d4765a2b8b389e25714cb1cef83b574222911a01d90c1bd69d2d320', 'exit_requested',
            'withdrawal_requested'
        ) AS event_name,
        address AS pod_address,
        substring(ifNull(data, ''), 3, 64) AS w0,
        substring(ifNull(data, ''), 67, 64) AS w1,
        substring(ifNull(data, ''), 131, 64) AS w2,
        -- Up to v1.5.0 pods name validators by beacon index, from v1.6.0 by sha256(pubkey ++ bytes16(0)).
        CAST(multiIf(
            topic0 IN ('0x2d0800bbc377ea54a08c5db6a87aafff5e3e9c8fead0eda110e40e0c10441449', '0x0e5fac175b83177cc047381e030d8fb3b42b37bd1c025e22c280facad62c32df', '0xb76a93bb649ece524688f1a01d184e0bbebcda58eae80c28a898bec3fb5a0963', '0x8a7335714231dbd551aaba6314f4a97a14c201e53a3e25e1140325cdf67d7a4e'),
                toUInt32(reinterpretAsUInt256(reverse(unhex(w0)))),
            topic0 IN ('0xa91c59033c3423e18b54d0acecebb4972f9ea95aedf5f4cae3b677b02eaf3a3f', '0x2a02361ffa66cf2c2da4682c2355a6adcaa9f6c227b6e6563e68480f9587626a'),
                toUInt32(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(topic2), 3))))),
            NULL
        ), 'Nullable(UInt32)') AS validator_index,
        if(
            topic0 = '0x606865b7934a25d4aed43f6cdb426403353fa4b3009c4d228407474581b01e23',
            lower(concat('0x', substring(ifNull(data, ''), 131, 96))),
            ''
        ) AS pubkey,
        multiIf(
            topic0 IN ('0xa01003766d3cd97cf2ade5429690bf5d206be7fb01ef9d3a0089ecf67bc11219', '0x101790c2993f6a4d962bd17c786126823ba1c4cf04ff4cccb2659d50fb20aee8', '0xcdae700d7241bc027168c53cf6f889763b0a2c88a65d77fc13a8a9fef0d8605f'),
                lower(concat('0x', w0)),
            topic0 IN ('0xe4866335761a51dcaff766448ab0af6064291ee5dc94e68492bb9cd757c1e350', '0x5ce0aa04ae51d52da6e680fbe0336d2e2432f7c3dc2d4f3193204c57b9072107'),
                lower(assumeNotNull(topic2)),
            topic0 IN ('0xc97b965b92ae7fd20095fe8eb7b99f81f95f8c4adffb22a19116d8eb2846b016', '0x42f9c9db2ca443e9ec62f4588bd0c9b241065c02c2a8001ac164ae1282dc7b94', '0x60d8ca014d4765a2b8b389e25714cb1cef83b574222911a01d90c1bd69d2d320', '0x8b2737bb64ab2f2dc09552dfa1c250399e6a42c7ea9f0e1c658f5d65d708ec05'),
                lower(assumeNotNull(topic1)),
            ''
        ) AS pubkey_hash,
        if(
            topic0 = '0x42f9c9db2ca443e9ec62f4588bd0c9b241065c02c2a8001ac164ae1282dc7b94',
            lower(assumeNotNull(topic2)),
            ''
        ) AS target_pubkey_hash,
        -- A pod that has never checkpointed proves balances at timestamp 0.
        nullIf(CAST(multiIf(
            topic0 IN ('0x0e5fac175b83177cc047381e030d8fb3b42b37bd1c025e22c280facad62c32df', '0xcdae700d7241bc027168c53cf6f889763b0a2c88a65d77fc13a8a9fef0d8605f', '0xb76a93bb649ece524688f1a01d184e0bbebcda58eae80c28a898bec3fb5a0963', '0x8a7335714231dbd551aaba6314f4a97a14c201e53a3e25e1140325cdf67d7a4e'),
                fromUnixTimestamp(toUInt32(reinterpretAsUInt256(reverse(unhex(w1))))),
            topic0 IN ('0x575796133bbed337e5b39aa49a30dc2556a91e0c6c2af4b7b886ae77ebef1076', '0x525408c201bc1576eb44116f6478f1c2a54775b19a043bcfdc708364f74f8e44', '0xa91c59033c3423e18b54d0acecebb4972f9ea95aedf5f4cae3b677b02eaf3a3f', '0xe4866335761a51dcaff766448ab0af6064291ee5dc94e68492bb9cd757c1e350', '0x2a02361ffa66cf2c2da4682c2355a6adcaa9f6c227b6e6563e68480f9587626a', '0x5ce0aa04ae51d52da6e680fbe0336d2e2432f7c3dc2d4f3193204c57b9072107'),
                fromUnixTimestamp(toUInt32(reinterpretAsUInt256(reverse(unhex(substring(assumeNotNull(topic1), 3)))))),
            NULL
        ), 'Nullable(DateTime)'), toDateTime(0)) AS proof_date_time,
        CAST(multiIf(
            topic0 IN ('0x0e5fac175b83177cc047381e030d8fb3b42b37bd1c025e22c280facad62c32df', '0xcdae700d7241bc027168c53cf6f889763b0a2c88a65d77fc13a8a9fef0d8605f', '0xb76a93bb649ece524688f1a01d184e0bbebcda58eae80c28a898bec3fb5a0963', '0x8a7335714231dbd551aaba6314f4a97a14c201e53a3e25e1140325cdf67d7a4e'),
                toUInt64(reinterpretAsUInt256(reverse(unhex(w2)))),
            topic0 = '0x8b2737bb64ab2f2dc09552dfa1c250399e6a42c7ea9f0e1c658f5d65d708ec05',
                toUInt64(reinterpretAsUInt256(reverse(unhex(w0)))),
            NULL
        ), 'Nullable(UInt64)') AS amount_gwei,
        CAST(multiIf(
            topic0 IN ('0x8947fd2ce07ef9cc302c4e8f0461015615d91ce851564839e91cc804c2f49d8e', '0x6fdd3dbdb173299608c0aa9f368735857c8842b581f8389238bf05bd04b3bf49', '0x525408c201bc1576eb44116f6478f1c2a54775b19a043bcfdc708364f74f8e44'),
                reinterpretAsInt256(reverse(unhex(w0))),
            NULL
        ), 'Nullable(Int256)') AS amount_wei,
        if(
            topic0 IN ('0xb76a93bb649ece524688f1a01d184e0bbebcda58eae80c28a898bec3fb5a0963', '0x8a7335714231dbd551aaba6314f4a97a14c201e53a3e25e1140325cdf67d7a4e', '0x8947fd2ce07ef9cc302c4e8f0461015615d91ce851564839e91cc804c2f49d8e'),
            lower(concat('0x', substring(assumeNotNull(topic1), 27))),
            ''
        ) AS recipient,
        CAST(if(
            topic0 = '0x575796133bbed337e5b39aa49a30dc2556a91e0c6c2af4b7b886ae77ebef1076',
            toUInt32(reinterpretAsUInt256(reverse(unhex(w0)))),
            NULL
        ), 'Nullable(UInt32)') AS validator_count,
        block_number AS event_block_number,
        transaction_hash,
        log_index
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND topic0 IN (
            '0x606865b7934a25d4aed43f6cdb426403353fa4b3009c4d228407474581b01e23',
            '0xa01003766d3cd97cf2ade5429690bf5d206be7fb01ef9d3a0089ecf67bc11219',
            '0xca8dfc8c5e0a67a74501c072a3325f685259bebbae7cfd230ab85198a78b70cd',
            '0x2d0800bbc377ea54a08c5db6a87aafff5e3e9c8fead0eda110e40e0c10441449',
            '0x101790c2993f6a4d962bd17c786126823ba1c4cf04ff4cccb2659d50fb20aee8',
            '0x0e5fac175b83177cc047381e030d8fb3b42b37bd1c025e22c280facad62c32df',
            '0xcdae700d7241bc027168c53cf6f889763b0a2c88a65d77fc13a8a9fef0d8605f',
            '0xb76a93bb649ece524688f1a01d184e0bbebcda58eae80c28a898bec3fb5a0963',
            '0x8a7335714231dbd551aaba6314f4a97a14c201e53a3e25e1140325cdf67d7a4e',
            '0x8947fd2ce07ef9cc302c4e8f0461015615d91ce851564839e91cc804c2f49d8e',
            '0x6fdd3dbdb173299608c0aa9f368735857c8842b581f8389238bf05bd04b3bf49',
            '0x575796133bbed337e5b39aa49a30dc2556a91e0c6c2af4b7b886ae77ebef1076',
            '0x525408c201bc1576eb44116f6478f1c2a54775b19a043bcfdc708364f74f8e44',
            '0xa91c59033c3423e18b54d0acecebb4972f9ea95aedf5f4cae3b677b02eaf3a3f',
            '0xe4866335761a51dcaff766448ab0af6064291ee5dc94e68492bb9cd757c1e350',
            '0x2a02361ffa66cf2c2da4682c2355a6adcaa9f6c227b6e6563e68480f9587626a',
            '0x5ce0aa04ae51d52da6e680fbe0336d2e2432f7c3dc2d4f3193204c57b9072107',
            '0xc97b965b92ae7fd20095fe8eb7b99f81f95f8c4adffb22a19116d8eb2846b016',
            '0x42f9c9db2ca443e9ec62f4588bd0c9b241065c02c2a8001ac164ae1282dc7b94',
            '0x60d8ca014d4765a2b8b389e25714cb1cef83b574222911a01d90c1bd69d2d320',
            '0x8b2737bb64ab2f2dc09552dfa1c250399e6a42c7ea9f0e1c658f5d65d708ec05'
        )
        -- Other contracts can emit the same signatures, so keep only logs from known pods. A pod is
        -- deployed before it emits, and both models fill from the tail without gaps, so
        -- int_eigenlayer_pod already holds every pod deployed up to this interval.
        AND address GLOBAL IN (
            SELECT pod_address
            FROM {{ index .dep "{{transformation}}" "int_eigenlayer_pod" "helpers" "from" }} FINAL
        )
) AS e
GLOBAL INNER JOIN
(
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
) AS b ON e.event_block_number = b.block_number;
