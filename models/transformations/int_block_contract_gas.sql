---
table: int_block_contract_gas
type: incremental
interval:
  type: block
  max: 1000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 10s"
  backfill: "@every 30s"
tags:
  - execution
  - gas
  - block
dependencies:
  - "{{transformation}}.int_transaction_call_frame"
  - "{{transformation}}.int_transaction_call_frame_opcode_gas"
---
-- Gas each contract used in a block, summed over every frame that called it in any transaction.
-- gas is the frames' own gas, excluding their children, so contracts add up without double counting. Root frames
-- count as a CALL to the transaction's target. Frames without a target or a call type are left out, and so are
-- contracts that used no gas (calls to accounts without code).
--
-- From Glamsterdam the root frame of a call also holds what the transaction pays outside its opcodes, such as an
-- authorization or the account a transfer creates. No contract used that, so only the root's opcodes count.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    target AS target_address,
    groupUniqArray(frame_call_type) AS call_types,
    argMin(transaction_hash, (transaction_index, call_frame_id)) AS first_transaction_hash,
    toUInt32(count()) AS call_count,
    sum(gas) AS gas
FROM (
    SELECT
        block_number,
        transaction_hash,
        transaction_index,
        call_frame_id,
        assumeNotNull(target_address) AS target,
        if(call_type = '' AND call_frame_id = 0, 'CALL', call_type) AS frame_call_type,
        multiIf(
            state_gas IS NULL OR call_frame_id != 0 OR call_type != '', gas,
            -- 0x01 to 0x1ff covers every precompile (0x100 is P256VERIFY)
            opcode_count = 0 AND lower(target) BETWEEN '0x0000000000000000000000000000000000000001'
                AND '0x00000000000000000000000000000000000001ff', gas,
            ifNull(root_opcode_gas, 0)) AS gas
    FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame" "helpers" "from" }} AS frames FINAL
    GLOBAL LEFT JOIN (
        SELECT block_number, transaction_hash, sum(gas) AS root_opcode_gas
        FROM {{ index .dep "{{transformation}}" "int_transaction_call_frame_opcode_gas" "helpers" "from" }} FINAL
        WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
            AND call_frame_id = 0
            AND state_gas IS NOT NULL
        GROUP BY block_number, transaction_hash
    ) AS root_opcodes USING (block_number, transaction_hash)
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND target_address IS NOT NULL
        AND (call_type != '' OR call_frame_id = 0)
)
GROUP BY block_number, target
HAVING gas > 0
