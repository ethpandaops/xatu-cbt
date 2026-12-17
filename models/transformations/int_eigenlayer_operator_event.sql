---
table: int_eigenlayer_operator_event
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
        topic0 IN ('0x8e8485583a2310d41f7c82b9427d0bd49bad74bb9cff9d3402a29d8f9b28a0e2', '0xa453db612af59e5521d6ab9284dc3e2d06af286eb1b1b7b771fce4716c19f2c1'), 'operator_registered',
        topic0 = '0xfebe5cd24b2cbc7b065b9d0fdeb904461e4afcff57dd57acda1e7832031ba7ac', 'operator_details_modified',
        topic0 = '0x773b54c04d756fcc5e678111f7d730de3be98192000799eee3d63716055a87c6', 'delegation_approver_updated',
        topic0 = '0x02a919ed0e2acad1dd90f17ef2fa4ae5462ee1339170034a8531cca4b6708090', 'operator_metadata_uri_updated',
        topic0 = '0xf0952b1c65271d819d39983d2abb044b9cace59bcc4d4dd389f586ebdcb15b41',
            if(reinterpretAsUInt256(reverse(unhex(w0))) = 1, 'operator_avs_registered', 'operator_avs_deregistered'),
        topic0 = '0xa89c1dc243d8908a96dd84944bcc97d6bc6ac00dd78e20621576be6a3c943713', 'avs_metadata_uri_updated',
        topic0 = '0x31629285ead2335ae0933f86ed2ae63321f7af77b4e6eaabc42c057880977e6c', 'operator_set_created',
        topic0 = '0x43232edf9071753d2321e5fa7e018363ee248e5f2142e6c08edd3265bfb4895e', 'operator_added_to_operator_set',
        'operator_removed_from_operator_set'
    ) AS event_name,
    multiIf(
        address = '0x39053d51b77dc0d36036fc1fcc8cb819df8ef37a', 'delegation_manager',
        address = '0x135dda560e946695d6f155dacafc6f1f25c1f5af', 'avs_directory',
        'allocation_manager'
    ) AS contract_name,
    if(
        topic0 IN ('0xa89c1dc243d8908a96dd84944bcc97d6bc6ac00dd78e20621576be6a3c943713', '0x31629285ead2335ae0933f86ed2ae63321f7af77b4e6eaabc42c057880977e6c'),
        '',
        lower(concat('0x', substring(assumeNotNull(topic1), 27)))
    ) AS operator,
    multiIf(
        topic0 = '0xf0952b1c65271d819d39983d2abb044b9cace59bcc4d4dd389f586ebdcb15b41', lower(concat('0x', substring(assumeNotNull(topic2), 27))),
        topic0 = '0xa89c1dc243d8908a96dd84944bcc97d6bc6ac00dd78e20621576be6a3c943713', lower(concat('0x', substring(assumeNotNull(topic1), 27))),
        topic0 IN ('0x31629285ead2335ae0933f86ed2ae63321f7af77b4e6eaabc42c057880977e6c', '0x43232edf9071753d2321e5fa7e018363ee248e5f2142e6c08edd3265bfb4895e', '0xad34c3070be1dffbcaa499d000ba2b8d9848aefcac3059df245dd95c4ece14fe'),
            lower(concat('0x', substring(w0, 25))),
        ''
    ) AS avs,
    CAST(if(
        topic0 IN ('0x31629285ead2335ae0933f86ed2ae63321f7af77b4e6eaabc42c057880977e6c', '0x43232edf9071753d2321e5fa7e018363ee248e5f2142e6c08edd3265bfb4895e', '0xad34c3070be1dffbcaa499d000ba2b8d9848aefcac3059df245dd95c4ece14fe'),
        toUInt32(reinterpretAsUInt256(reverse(unhex(w1)))),
        NULL
    ), 'Nullable(UInt32)') AS operator_set_id,
    multiIf(
        -- OperatorRegistered and OperatorDetailsModified before the slashing upgrade carry
        -- OperatorDetails(earningsReceiver, delegationApprover, stakerOptOutWindowBlocks)
        topic0 IN ('0x8e8485583a2310d41f7c82b9427d0bd49bad74bb9cff9d3402a29d8f9b28a0e2', '0xfebe5cd24b2cbc7b065b9d0fdeb904461e4afcff57dd57acda1e7832031ba7ac'),
            lower(concat('0x', substring(w1, 25))),
        topic0 IN ('0xa453db612af59e5521d6ab9284dc3e2d06af286eb1b1b7b771fce4716c19f2c1', '0x773b54c04d756fcc5e678111f7d730de3be98192000799eee3d63716055a87c6'),
            lower(concat('0x', substring(w0, 25))),
        ''
    ) AS delegation_approver,
    if(
        topic0 IN ('0x02a919ed0e2acad1dd90f17ef2fa4ae5462ee1339170034a8531cca4b6708090', '0xa89c1dc243d8908a96dd84944bcc97d6bc6ac00dd78e20621576be6a3c943713'),
        toValidUTF8(substring(unhex(substring(hex, 129)), 1, toUInt64(reinterpretAsUInt256(reverse(unhex(w1)))))),
        ''
    ) AS metadata_uri,
    block_number AS event_block_number,
    block_date_time AS event_date_time,
    transaction_hash,
    log_index
FROM
(
    SELECT
        l.address AS address,
        l.topic0 AS topic0,
        l.topic1 AS topic1,
        l.topic2 AS topic2,
        substring(ifNull(l.data, ''), 3) AS hex,
        substring(hex, 1, 64) AS w0,
        substring(hex, 65, 64) AS w1,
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
            (l.address = '0x39053d51b77dc0d36036fc1fcc8cb819df8ef37a' AND l.topic0 IN (
                '0x8e8485583a2310d41f7c82b9427d0bd49bad74bb9cff9d3402a29d8f9b28a0e2',
                '0xa453db612af59e5521d6ab9284dc3e2d06af286eb1b1b7b771fce4716c19f2c1',
                '0xfebe5cd24b2cbc7b065b9d0fdeb904461e4afcff57dd57acda1e7832031ba7ac',
                '0x773b54c04d756fcc5e678111f7d730de3be98192000799eee3d63716055a87c6',
                '0x02a919ed0e2acad1dd90f17ef2fa4ae5462ee1339170034a8531cca4b6708090'
            ))
            OR (l.address = '0x135dda560e946695d6f155dacafc6f1f25c1f5af' AND l.topic0 IN (
                '0xf0952b1c65271d819d39983d2abb044b9cace59bcc4d4dd389f586ebdcb15b41',
                '0xa89c1dc243d8908a96dd84944bcc97d6bc6ac00dd78e20621576be6a3c943713'
            ))
            OR (l.address = '0x948a420b8cc1d6bfd0b6087c2e7c344a2cd0bc39' AND l.topic0 IN (
                '0xa89c1dc243d8908a96dd84944bcc97d6bc6ac00dd78e20621576be6a3c943713',
                '0x31629285ead2335ae0933f86ed2ae63321f7af77b4e6eaabc42c057880977e6c',
                '0x43232edf9071753d2321e5fa7e018363ee248e5f2142e6c08edd3265bfb4895e',
                '0xad34c3070be1dffbcaa499d000ba2b8d9848aefcac3059df245dd95c4ece14fe'
            ))
        )
);
