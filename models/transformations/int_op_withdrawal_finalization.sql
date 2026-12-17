---
table: int_op_withdrawal_finalization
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
  - "{{transformation}}.int_op_portal_event"
  - "{{external}}.canonical_execution_traces"
---
-- One row per WithdrawalFinalized event, with the proof it used. OptimismPortal2
-- keeps one proof per withdrawal and submitter, and finalizes through the proof
-- of the caller of finalizeWithdrawalTransaction, or of the address passed to
-- finalizeWithdrawalTransactionExternalProof. The call is found in the traces and
-- matched to its event by re-hashing its withdrawal, as int_op_withdrawal_proof
-- does. Calls under a reverted frame are left out. Earlier portals kept one proof
-- per withdrawal, so proof_submitter names no proof there.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
finalizations AS (
    SELECT block_number, block_date_time, transaction_index, transaction_hash, log_index, portal,
        assumeNotNull(withdrawal_hash) AS withdrawal_hash,
        assumeNotNull(success) AS success
    FROM {{ index .dep "{{transformation}}" "int_op_portal_event" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND event_name = 'withdrawal_finalized'
),
frames AS (
    SELECT
        transaction_hash,
        action_from,
        action_to,
        action_call_type,
        ifNull(action_input, '') AS input,
        ifNull(error, '') != '' AS failed,
        if(ifNull(trace_address, '') = '', '', concat(trace_address, '_')) AS frame_path,
        groupArrayIf(frame_path, failed) OVER (PARTITION BY transaction_hash) AS failed_paths
    FROM (
        SELECT *
        FROM {{ index .dep "{{external}}" "canonical_execution_traces" "helpers" "from" }}
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND meta_network_name = '{{ .env.NETWORK }}'
            AND (block_number, transaction_hash) GLOBAL IN (SELECT block_number, transaction_hash FROM finalizations)
        LIMIT 1 BY block_number, transaction_hash, internal_index
    )
),
calls AS (
    SELECT
        transaction_hash,
        assumeNotNull(action_to) AS portal,
        action_from AS caller,
        11 + 2 * reinterpretAsUInt64(reverse(unhex(substring(input, 59, 16)))) AS t,
        reinterpretAsUInt64(reverse(unhex(substring(input, t + 432, 16)))) AS data_size,
        CAST(lower(concat('0x', hex(keccak256(unhex(substring(input, t, 448 + 64 * intDiv(data_size + 31, 32))))))) AS FixedString(66)) AS withdrawal_hash,
        if(startsWith(input, '0x43ca1c50'), lower(concat('0x', substring(input, 99, 40))), caller) AS proof_submitter
    FROM frames
    WHERE action_call_type = 'call'
        AND (startsWith(input, '0x8c3152e9') OR startsWith(input, '0x43ca1c50'))
        AND NOT arrayExists(path -> startsWith(frame_path, path), failed_paths)
        -- The tuple offset and the data length must point inside the calldata.
        AND length(input) >= 11 + 64 * 7
        AND t + 448 + 2 * data_size <= length(input) + 1
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    f.block_number AS block_number,
    f.block_date_time AS block_date_time,
    f.transaction_index AS transaction_index,
    f.transaction_hash AS transaction_hash,
    f.log_index AS log_index,
    f.portal AS portal,
    f.withdrawal_hash AS withdrawal_hash,
    f.success AS success,
    c.caller AS caller,
    c.proof_submitter AS proof_submitter
FROM finalizations AS f
GLOBAL LEFT JOIN (
    SELECT transaction_hash, portal, withdrawal_hash, any(caller) AS caller, any(proof_submitter) AS proof_submitter
    FROM calls
    GROUP BY transaction_hash, portal, withdrawal_hash
) AS c
    ON c.transaction_hash = f.transaction_hash
    AND c.portal = f.portal
    AND c.withdrawal_hash = f.withdrawal_hash
SETTINGS join_use_nulls = 1
