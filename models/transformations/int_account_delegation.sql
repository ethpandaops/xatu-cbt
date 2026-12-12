---
table: int_account_delegation
type: incremental
interval:
  type: block
  max: 10000
fill:
  direction: "tail"
  allow_gap_skipping: false
schedules:
  forwardfill: "@every 5m"
  backfill: "@every 30s"
tags:
  - execution
  - eip7702
dependencies:
  - "{{external}}.canonical_execution_code_diffs"
---
-- One row per EIP-7702 delegation that took effect: an account whose code a transaction set to, replaced with
-- or cleared from a delegation indicator, 0xef0100 followed by the delegate's address.
--
-- change is set (no delegation before), replace (a different delegate before) or clear (empty code after).
-- Re-signing the delegate an account already has leaves its code unchanged, so it has no code diff and no row
-- here. canonical_execution_code_diffs holds each account once per transaction with its code before and after,
-- so several authorisations for one account in one transaction show as their net effect.
--
-- canonical_execution_code_diffs only has rows where code changed, so a block without one is not a hole and
-- no completeness check fits it. Holes Cannon leaves while it backfills show up as missing delegations.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    (code) -> startsWith(lower(code), '0xef0100') AND length(code) = 48 AS is_delegation,
    (code) -> concat('0x', substring(lower(code), 9, 40)) AS delegate_of
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    block_number,
    toUInt32(transaction_index) AS transaction_index,
    transaction_hash,
    lower(address) AS authority,
    multiIf(
        is_delegation(to_value) AND NOT is_delegation(from_value), 'set',
        is_delegation(to_value), 'replace',
        'clear'
    ) AS change,
    if(is_delegation(to_value), delegate_of(to_value), NULL) AS delegate,
    if(is_delegation(from_value), delegate_of(from_value), NULL) AS previous_delegate
FROM {{ index .dep "{{external}}" "canonical_execution_code_diffs" "helpers" "from" }} FINAL
WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
    AND meta_network_name = '{{ .env.NETWORK }}'
    AND (
        is_delegation(to_value)
        OR (is_delegation(from_value) AND replaceRegexpOne(to_value, '^0x', '') = '')
    )
SETTINGS parallel_distributed_insert_select = 0
