---
table: int_lighter_contract_change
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
dependencies:
  - "{{external}}.canonical_execution_storage_diffs"
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
  - "{{transformation}}.dim_bridge_contract"
---
-- One row per change to what the Lighter contracts run, trust or allow, per transaction.
-- From storage, as previous and new address:
--   implementation      a proxy in dim_bridge_contract got new code (the EIP-1967 slot Lighter's proxies
--                       use). For the verifier proxy this is a new batch verifier.
--   verifier            the rollup's batch verifier, slot 4
--   desert_verifier     the verifier of desert exits, slot 5
--   governance          the rollup's governance contract, slot 6
--   additional          the rollup's second implementation, low 20 bytes of slot 7
--   state_root_verifier the one-time verifier that authorises a state root replacement, slot 0x1ee
-- The slots are those of the rollup's Storage and ExtendableStorage layout, which every version keeps.
-- Duplicate storage diff rows collapse in the GROUP BY, so the scan skips FINAL.
-- From events, with new_value as described:
--   desert_mode         DesertMode(): the rollup froze so that accounts can only exit with proofs, true
--   pause_started, pause_extended  PauseStarted/PauseExtended(uint8 indexed tier, address indexed guardian,
--                       uint64 startedAt, uint64 expiresAt, uint64 cooldownEndsAt): tier N until expiresAt
--   pause_ended         PauseEnded(uint8 indexed tier, address indexed actor, uint64 cooldownEndsAt): tier N
--   pause_guardian, emergency_guardian  PauseGuardianChanged/EmergencyGuardianChanged(address indexed old,
--                       address indexed new): previous and new guardian
--   governor            NewGovernor(address): the new governor
--   validator_added, validator_removed  ValidatorStatusUpdate(address, bool): the validator
--   upgrade_announced   gatekeeper NoticePeriodStart(uint256 indexed versionId, address[] newTargets,
--                       uint256 noticePeriod): the new targets in managed-contract order, zero for
--                       unchanged, with the version and notice period in seconds
--   upgrade_cancelled   gatekeeper UpgradeCancel(uint256 indexed versionId): the version
--   notice_period       gatekeeper NoticePeriodChange(uint256): the new notice period in seconds
--
-- dim_bridge_contract is scheduled, so it gives this model no bounds. Until its first run has loaded
-- Lighter's contracts, this first statement fails the interval, and CBT retries it instead of recording
-- it with no rows.
SELECT throwIf(
    (SELECT count() FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL WHERE chain = 'lighter') = 0,
    'dim_bridge_contract has no Lighter contracts yet'
);

INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
contracts AS (
    SELECT DISTINCT address, role
    FROM {{ index .dep "{{transformation}}" "dim_bridge_contract" "helpers" "from" }} FINAL
    WHERE chain = 'lighter' AND role IN ('rollup', 'verifier', 'governance', 'upgrade_gatekeeper')
),
slot_changes AS (
    SELECT
        d.block_number AS block_number,
        any(d.transaction_index) AS transaction_index,
        d.transaction_hash AS transaction_hash,
        d.address AS contract,
        any(c.role) AS contract_role,
        multiIf(
            d.slot = '0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc', 'implementation',
            d.slot = '0x0000000000000000000000000000000000000000000000000000000000000004', 'verifier',
            d.slot = '0x0000000000000000000000000000000000000000000000000000000000000005', 'desert_verifier',
            d.slot = '0x0000000000000000000000000000000000000000000000000000000000000006', 'governance',
            d.slot = '0x0000000000000000000000000000000000000000000000000000000000000007', 'additional',
            'state_root_verifier'
        ) AS change,
        lower(concat('0x', substring(argMin(d.from_value, d.internal_index), 27, 40))) AS previous_value,
        lower(concat('0x', substring(argMax(d.to_value, d.internal_index), 27, 40))) AS new_value
    FROM {{ index .dep "{{external}}" "canonical_execution_storage_diffs" "helpers" "from" }} AS d
    GLOBAL INNER JOIN contracts AS c ON d.address = c.address
    WHERE d.block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND d.meta_network_name = '{{ .env.NETWORK }}'
        AND d.address GLOBAL IN (SELECT address FROM contracts)
        AND d.slot IN (
            '0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc',
            '0x0000000000000000000000000000000000000000000000000000000000000004',
            '0x0000000000000000000000000000000000000000000000000000000000000005',
            '0x0000000000000000000000000000000000000000000000000000000000000006',
            '0x0000000000000000000000000000000000000000000000000000000000000007',
            '0x00000000000000000000000000000000000000000000000000000000000001ee'
        )
        AND (
            (
                c.role IN ('rollup', 'verifier', 'governance')
                AND d.slot = '0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc'
            )
            OR (
                c.role = 'rollup'
                AND d.slot IN (
                    '0x0000000000000000000000000000000000000000000000000000000000000004',
                    '0x0000000000000000000000000000000000000000000000000000000000000005',
                    '0x0000000000000000000000000000000000000000000000000000000000000006',
                    '0x0000000000000000000000000000000000000000000000000000000000000007',
                    '0x00000000000000000000000000000000000000000000000000000000000001ee'
                )
            )
        )
    GROUP BY d.block_number, d.transaction_hash, d.address, d.slot
),
logs AS (
    SELECT
        l.block_number AS block_number,
        l.transaction_index AS transaction_index,
        l.transaction_hash AS transaction_hash,
        l.log_index AS log_index,
        l.address AS contract,
        c.role AS contract_role,
        l.topic0 AS topic0,
        ifNull(l.topic1, '') AS topic1,
        ifNull(l.topic2, '') AS topic2,
        ifNull(l.data, '') AS log_data,
        multiIf(
            l.topic0 = '0x9f7e400a81dddbf1c18b1c37f82aa303d166295ca4b577eb2a7c23d4b704ba89', 'desert_mode',
            l.topic0 = '0xc06cb26e9b6eb841080fda2cc79e17be0775c244770d10bf8242d3338c376f62', 'pause_started',
            l.topic0 = '0x3d6342e4248e31eb642d12357e37d76ab0839b3e2db7b1fca48522351d575150', 'pause_extended',
            l.topic0 = '0xd5b0b2182cf10d40c30fa3177800e544e260a4915b5e37046765078df855cf39', 'pause_ended',
            l.topic0 = '0xecd28f4c275f6f16f8579ec28c3e7c3658b59088d30de9ddd62b8ca1977ef6ee', 'pause_guardian',
            l.topic0 = '0xc0cf06c8aac34052209a818a44d0ad3d4ed78bde060b69f7a4ce24560ad51068', 'emergency_guardian',
            l.topic0 = '0x5425363a03f182281120f5919107c49c7a1a623acc1cbc6df468b6f0c11fcf8c', 'governor',
            l.topic0 = '0x065b77b53864e46fda3d8986acb51696223d6dde7ced42441eb150bae6d48136',
                if(substring(log_data, 130, 1) = '1', 'validator_added', 'validator_removed'),
            l.topic0 = '0xabce748366d7d01473824f1bee75dc176759f56b88f00253e4a10d7528ca806f', 'upgrade_announced',
            l.topic0 = '0x55cd34119fd31f1a8cc60aad1098023b450274eef2294e3e1b6dd452d58ce6fd', 'upgrade_cancelled',
            'notice_period'
        ) AS change
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} AS l FINAL
    GLOBAL INNER JOIN contracts AS c ON l.address = c.address
    WHERE l.block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND l.meta_network_name = '{{ .env.NETWORK }}'
        AND (
            (c.role = 'rollup' AND l.topic0 = '0x9f7e400a81dddbf1c18b1c37f82aa303d166295ca4b577eb2a7c23d4b704ba89')
            OR (c.role = 'governance' AND l.topic0 IN (
                '0xc06cb26e9b6eb841080fda2cc79e17be0775c244770d10bf8242d3338c376f62',
                '0x3d6342e4248e31eb642d12357e37d76ab0839b3e2db7b1fca48522351d575150',
                '0xd5b0b2182cf10d40c30fa3177800e544e260a4915b5e37046765078df855cf39',
                '0xecd28f4c275f6f16f8579ec28c3e7c3658b59088d30de9ddd62b8ca1977ef6ee',
                '0xc0cf06c8aac34052209a818a44d0ad3d4ed78bde060b69f7a4ce24560ad51068',
                '0x5425363a03f182281120f5919107c49c7a1a623acc1cbc6df468b6f0c11fcf8c',
                '0x065b77b53864e46fda3d8986acb51696223d6dde7ced42441eb150bae6d48136'
            ))
            OR (c.role = 'upgrade_gatekeeper' AND l.topic0 IN (
                '0xabce748366d7d01473824f1bee75dc176759f56b88f00253e4a10d7528ca806f',
                '0x55cd34119fd31f1a8cc60aad1098023b450274eef2294e3e1b6dd452d58ce6fd',
                '0xf2b18f8abbd8a0d0c1fb8245146eedf5304887b12f6395b548ca238e054a1483'
            ))
        )
),
event_changes AS (
    SELECT
        block_number,
        transaction_index,
        transaction_hash,
        contract,
        contract_role,
        change,
        multiIf(
            change = 'desert_mode', 'false',
            change IN ('pause_guardian', 'emergency_guardian'), lower(concat('0x', substring(topic1, 27, 40))),
            ''
        ) AS previous_value,
        multiIf(
            change = 'desert_mode', 'true',
            change IN ('pause_started', 'pause_extended'), concat(
                'tier ', toString(reinterpretAsUInt8(reverse(unhex(substring(topic1, 3, 64))))),
                ' until ', toString(toDateTime(reinterpretAsUInt64(reverse(unhex(substring(log_data, 67, 64))))), 'UTC')
            ),
            change = 'pause_ended', concat('tier ', toString(reinterpretAsUInt8(reverse(unhex(substring(topic1, 3, 64)))))),
            change IN ('pause_guardian', 'emergency_guardian'), lower(concat('0x', substring(topic2, 27, 40))),
            change IN ('governor', 'validator_added', 'validator_removed'), lower(concat('0x', substring(log_data, 27, 40))),
            change = 'upgrade_announced', concat(
                arrayStringConcat(
                    arrayMap(
                        i -> lower(concat('0x', substring(log_data, 3 + 2 * reinterpretAsUInt64(reverse(unhex(substring(log_data, 3, 64)))) + 64 * i + 24, 40))),
                        range(1, toUInt64(reinterpretAsUInt64(reverse(unhex(substring(log_data, 3 + 2 * reinterpretAsUInt64(reverse(unhex(substring(log_data, 3, 64)))), 64))))) + 1)
                    ),
                    ','
                ),
                ' version ', toString(reinterpretAsUInt256(reverse(unhex(substring(topic1, 3, 64))))),
                ' notice ', toString(reinterpretAsUInt256(reverse(unhex(substring(log_data, 67, 64))))), 's'
            ),
            change = 'upgrade_cancelled', toString(reinterpretAsUInt256(reverse(unhex(substring(topic1, 3, 64))))),
            toString(reinterpretAsUInt256(reverse(unhex(substring(log_data, 3, 64)))))
        ) AS new_value
    FROM logs
),
changes AS (
    SELECT * FROM slot_changes WHERE previous_value != new_value
    UNION ALL
    SELECT * FROM event_changes
),
blocks AS (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND block_number GLOBAL IN (SELECT block_number FROM changes)
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    'lighter' AS chain,
    toUInt32(ch.block_number) AS block_number,
    b.block_date_time AS block_date_time,
    toUInt32(ch.transaction_index) AS transaction_index,
    ch.transaction_hash AS transaction_hash,
    ch.contract AS contract,
    ch.contract_role AS contract_role,
    ch.change AS change,
    ch.previous_value AS previous_value,
    ch.new_value AS new_value
FROM changes AS ch
GLOBAL INNER JOIN blocks AS b ON ch.block_number = b.block_number
