---
table: int_layerzero_config_change
type: incremental
interval:
  type: block
  max: 50000
fill:
  direction: "head"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - execution
  - bridge
  - layerzero
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- Every change to how LayerZero apps on Ethereum send and verify messages, one
-- row per event, or per entry for the events that set defaults for several
-- endpoint IDs at once.
--
-- From the EndpointV2 in dim_bridge_contract, the message library each app and
-- endpoint ID uses, and who may configure an app:
--   SendLibrarySet(address sender, uint32 eid, address newLib)
--   ReceiveLibrarySet(address receiver, uint32 eid, address newLib)
--   DefaultSendLibrarySet(uint32 eid, address newLib)
--   DefaultReceiveLibrarySet(uint32 eid, address newLib)
--   ReceiveLibraryTimeoutSet(address receiver, uint32 eid, address oldLib, uint256 expiry)
--   DefaultReceiveLibraryTimeoutSet(uint32 eid, address oldLib, uint256 expiry)
--   LibraryRegistered(address newLib)
--   DelegateSet(address sender, address delegate)
-- From its send and receive libraries, the DVN sets and executors:
--   UlnConfigSet(address oapp, uint32 eid, UlnConfig config)
--   DefaultUlnConfigsSet((uint32 eid, UlnConfig config)[] params)
--   ExecutorConfigSet(address oapp, uint32 eid, (uint32 maxMessageSize, address executor) config)
--   DefaultExecutorConfigsSet((uint32 eid, (uint32 maxMessageSize, address executor) config)[] params)
-- where UlnConfig is (uint64 confirmations, uint8 requiredDVNCount,
-- uint8 optionalDVNCount, uint8 optionalDVNThreshold, address[] requiredDVNs,
-- address[] optionalDVNs). A zero count means the app uses the default, and 255
-- means it requires none.
-- From any contract, the remote peer an app trusts for an endpoint ID:
--   PeerSet(uint32 eid, bytes32 peer)
-- Apps are not registered anywhere, so PeerSet is kept from every contract
-- that emits it.
-- dim_bridge_contract is scheduled, so it gives this model no bounds. Until its
-- first run has loaded the LayerZero contracts, this first statement fails the
-- interval, and CBT retries it instead of recording it with no rows.
SELECT throwIf(
    '{{ .env.NETWORK }}' = 'mainnet'
    AND (
        SELECT count()
        FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
        WHERE chain = 'layerzero'
    ) = 0,
    'dim_bridge_contract has no LayerZero contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
contracts AS (
    SELECT DISTINCT address, role
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE protocol = 'layerzero_v2' AND role IN ('endpoint', 'send_library', 'receive_library')
),
logs AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        address,
        topic0,
        data
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        -- The LayerZero contracts are mainnet contracts, so other networks read nothing.
        AND '{{ .env.NETWORK }}' = 'mainnet'
        AND (
            (
                topic0 = '0x238399d427b947898edb290f5ff0f9109849b1c3ba196a42e35f00c50a54b98b'
                AND length(data) = 130
            )
            OR (
                address GLOBAL IN (SELECT address FROM contracts WHERE role = 'endpoint')
                AND topic0 IN (
                    '0x4cff966ebee29a156dcb34cf72c1d06231fb1777f6bdf6e8089819232f002b1c',
                    '0xcd6f92f5ac6185a5acfa02c92090746cec64d777269cbcd0ed031e396657a1c2',
                    '0x16aa0f528038ab41019e95bae5b418a50ba8532c5800e3b7ea2f517d3fa625f5',
                    '0xc16891855cffb4a5ac51ac11864a3f3c96ba816cc45fe686c987ae36277de5ec',
                    '0x4e0a5bbfa0c11a64effb1ada324b5437a17272e1aed9320398715ef71bb20928',
                    '0x55b28633cdb29709386f555dfc54418592ad475ce7a65a78ac5928af60ffb8f8',
                    '0x6b374d56679ca9463f27c85c6311e2bb7fde69bf201d3da39d53f10bd9d78af5',
                    '0x6ee10e9ed4d6ce9742703a498707862f4b00f1396a87195eb93267b3d7983981'
                )
            )
            OR (
                address GLOBAL IN (SELECT address FROM contracts WHERE role IN ('send_library', 'receive_library'))
                AND topic0 IN (
                    '0x82118522aa536ac0e96cc5c689407ae42b89d592aa133890a01f1509842f5081',
                    '0xaaf3aaa0c11056e86ac56eb653e25b005ca1a7d4dcd21ba24647f7ab63f3b560',
                    '0x779cb2dd9d2bb1be1737d05435d744facbfb84a2a4912e21379d39beddcdc805',
                    '0x2b001e1c6683bf79cc52891bd7215b204c787d18134fc7f3d21b4f32a49e47de'
                )
            )
        )
),
-- One row per event, with uln_offset pointing at the UlnConfig tuple for
-- UlnConfigSet.
single_entries AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        toUInt32(0) AS entry_index,
        address AS contract,
        data,
        multiIf(
            topic0 = '0x238399d427b947898edb290f5ff0f9109849b1c3ba196a42e35f00c50a54b98b', 'peer_set',
            topic0 = '0x4cff966ebee29a156dcb34cf72c1d06231fb1777f6bdf6e8089819232f002b1c', 'send_library_set',
            topic0 = '0xcd6f92f5ac6185a5acfa02c92090746cec64d777269cbcd0ed031e396657a1c2', 'receive_library_set',
            topic0 = '0x16aa0f528038ab41019e95bae5b418a50ba8532c5800e3b7ea2f517d3fa625f5', 'default_send_library_set',
            topic0 = '0xc16891855cffb4a5ac51ac11864a3f3c96ba816cc45fe686c987ae36277de5ec', 'default_receive_library_set',
            topic0 = '0x4e0a5bbfa0c11a64effb1ada324b5437a17272e1aed9320398715ef71bb20928', 'receive_library_timeout_set',
            topic0 = '0x55b28633cdb29709386f555dfc54418592ad475ce7a65a78ac5928af60ffb8f8', 'default_receive_library_timeout_set',
            topic0 = '0x6b374d56679ca9463f27c85c6311e2bb7fde69bf201d3da39d53f10bd9d78af5', 'library_registered',
            topic0 = '0x6ee10e9ed4d6ce9742703a498707862f4b00f1396a87195eb93267b3d7983981', 'delegate_set',
            topic0 = '0x82118522aa536ac0e96cc5c689407ae42b89d592aa133890a01f1509842f5081', 'uln_config_set',
            'executor_config_set'
        ) AS event_name,
        multiIf(
            event_name = 'peer_set', address,
            event_name IN (
                'send_library_set', 'receive_library_set', 'receive_library_timeout_set',
                'delegate_set', 'uln_config_set', 'executor_config_set'
            ), concat('0x', substring(data, 27, 40)),
            NULL
        ) AS oapp,
        multiIf(
            event_name IN ('peer_set', 'default_send_library_set', 'default_receive_library_set', 'default_receive_library_timeout_set'),
                reinterpretAsUInt32(reverse(unhex(substring(data, 59, 8)))),
            event_name = 'library_registered' OR event_name = 'delegate_set', NULL,
            reinterpretAsUInt32(reverse(unhex(substring(data, 123, 8))))
        ) AS eid,
        multiIf(
            event_name IN ('send_library_set', 'receive_library_set', 'receive_library_timeout_set'), concat('0x', substring(data, 155, 40)),
            event_name IN ('default_send_library_set', 'default_receive_library_set', 'default_receive_library_timeout_set'), concat('0x', substring(data, 91, 40)),
            event_name = 'library_registered', concat('0x', substring(data, 27, 40)),
            NULL
        ) AS library,
        multiIf(
            event_name = 'receive_library_timeout_set', reinterpretAsUInt256(reverse(unhex(substring(data, 195, 64)))),
            event_name = 'default_receive_library_timeout_set', reinterpretAsUInt256(reverse(unhex(substring(data, 131, 64)))),
            NULL
        ) AS expiry,
        if(event_name = 'delegate_set', concat('0x', substring(data, 91, 40)), NULL) AS delegate,
        if(event_name = 'peer_set', concat('0x', substring(data, 67, 64)), NULL) AS peer,
        if(event_name = 'executor_config_set', concat('0x', substring(data, 219, 40)), NULL) AS executor,
        if(event_name = 'executor_config_set', reinterpretAsUInt32(reverse(unhex(substring(data, 187, 8)))), NULL) AS max_message_size,
        if(
            event_name = 'uln_config_set',
            toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 131, 64))))),
            NULL
        ) AS uln_offset
    FROM logs
    WHERE topic0 NOT IN (
        '0xaaf3aaa0c11056e86ac56eb653e25b005ca1a7d4dcd21ba24647f7ab63f3b560',
        '0x2b001e1c6683bf79cc52891bd7215b204c787d18134fc7f3d21b4f32a49e47de'
    )
),
-- DefaultUlnConfigsSet: the array starts at the offset in the first word. Each
-- element is a dynamic tuple, so the array holds offsets to the elements, and
-- each element holds the eid and an offset to its UlnConfig.
default_uln_entries AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        toUInt32(i) AS entry_index,
        address AS contract,
        data,
        'default_uln_config_set' AS event_name,
        CAST(NULL AS Nullable(String)) AS oapp,
        array_start + 32 + toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * (array_start + 32 + 32 * i), 64))))) AS element_start,
        reinterpretAsUInt32(reverse(unhex(substring(data, 3 + 2 * element_start + 56, 8)))) AS eid,
        element_start + toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * (element_start + 32), 64))))) AS uln_offset
    FROM (
        SELECT
            *,
            toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3, 64))))) AS array_start
        FROM logs
        WHERE topic0 = '0xaaf3aaa0c11056e86ac56eb653e25b005ca1a7d4dcd21ba24647f7ab63f3b560'
    )
    ARRAY JOIN range(toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * array_start, 64)))))) AS i
),
-- DefaultExecutorConfigsSet: an array of static (eid, maxMessageSize,
-- executor) tuples, three words each.
default_executor_entries AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        log_index,
        toUInt32(i) AS entry_index,
        address AS contract,
        'default_executor_config_set' AS event_name,
        array_start + 32 + 96 * i AS element_start,
        reinterpretAsUInt32(reverse(unhex(substring(data, 3 + 2 * element_start + 56, 8)))) AS eid,
        reinterpretAsUInt32(reverse(unhex(substring(data, 3 + 2 * (element_start + 32) + 56, 8)))) AS max_message_size,
        concat('0x', substring(data, 3 + 2 * (element_start + 64) + 24, 40)) AS executor
    FROM (
        SELECT
            *,
            toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3, 64))))) AS array_start
        FROM logs
        WHERE topic0 = '0x2b001e1c6683bf79cc52891bd7215b204c787d18134fc7f3d21b4f32a49e47de'
    )
    ARRAY JOIN range(toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * array_start, 64)))))) AS i
),
entries AS (
    SELECT
        block_number, transaction_index, transaction_hash, log_index, entry_index, contract, data, event_name,
        oapp, eid, library, expiry, delegate, peer, executor, max_message_size, uln_offset
    FROM single_entries
    UNION ALL
    SELECT
        block_number, transaction_index, transaction_hash, log_index, entry_index, contract, data, event_name,
        oapp, eid, NULL, NULL, NULL, NULL, NULL, NULL, uln_offset
    FROM default_uln_entries
    UNION ALL
    SELECT
        block_number, transaction_index, transaction_hash, log_index, entry_index, contract, '', event_name,
        NULL, eid, NULL, NULL, NULL, NULL, executor, max_message_size, NULL
    FROM default_executor_entries
),
-- UlnConfig fields, read at uln_offset. The two address arrays sit at offsets
-- relative to the start of the tuple.
decoded AS (
    SELECT
        *,
        ifNull(uln_offset, 0) AS t,
        t + toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * (t + 128), 64))))) AS required_start,
        t + toUInt32(reinterpretAsUInt256(reverse(unhex(substring(data, 3 + 2 * (t + 160), 64))))) AS optional_start
    FROM entries
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM logs)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    toUInt32(d.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(d.transaction_index) AS transaction_index,
    d.transaction_hash AS transaction_hash,
    toUInt32(d.log_index) AS log_index,
    d.entry_index AS entry_index,
    d.contract AS contract,
    d.event_name AS event_name,
    d.oapp AS oapp,
    d.eid AS eid,
    d.library AS library,
    d.expiry AS expiry,
    d.delegate AS delegate,
    d.peer AS peer,
    d.executor AS executor,
    d.max_message_size AS max_message_size,
    if(d.uln_offset IS NULL, NULL, toUInt64(reinterpretAsUInt256(reverse(unhex(substring(d.data, 3 + 2 * d.t + 48, 16)))))) AS confirmations,
    if(d.uln_offset IS NULL, NULL, reinterpretAsUInt8(unhex(substring(d.data, 3 + 2 * (d.t + 32) + 62, 2)))) AS required_dvn_count,
    if(d.uln_offset IS NULL, NULL, reinterpretAsUInt8(unhex(substring(d.data, 3 + 2 * (d.t + 64) + 62, 2)))) AS optional_dvn_count,
    if(d.uln_offset IS NULL, NULL, reinterpretAsUInt8(unhex(substring(d.data, 3 + 2 * (d.t + 96) + 62, 2)))) AS optional_dvn_threshold,
    if(
        d.uln_offset IS NULL,
        [],
        arrayMap(
            j -> concat('0x', substring(d.data, 3 + 2 * (d.required_start + 32 + 32 * j) + 24, 40)),
            range(least(toUInt32(reinterpretAsUInt256(reverse(unhex(substring(d.data, 3 + 2 * d.required_start, 64))))), 255))
        )
    ) AS required_dvns,
    if(
        d.uln_offset IS NULL,
        [],
        arrayMap(
            j -> concat('0x', substring(d.data, 3 + 2 * (d.optional_start + 32 + 32 * j) + 24, 40)),
            range(least(toUInt32(reinterpretAsUInt256(reverse(unhex(substring(d.data, 3 + 2 * d.optional_start, 64))))), 255))
        )
    ) AS optional_dvns
FROM decoded AS d
GLOBAL INNER JOIN blocks AS b ON d.block_number = b.block_number
