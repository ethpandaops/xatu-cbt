---
table: int_validator_pq_registration_request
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
  - validator
dependencies:
  - "{{external}}.canonical_execution_logs"
  - "{{external}}.canonical_execution_block"
---
-- Requests logged by the validator PQ registration contract (EIP-8483), as sent. A log only means that the contract
-- accepted the call. The consensus layer processes requests from Heze on and may refuse them, which
-- fct_validator_pq_registration_by_withdrawal_address_daily evaluates.
--
-- Each accepted call emits one anonymous log, and the contract emits no others. Its data is a record of 150 bytes:
--   source_address (20) ++ validator_pubkey (48) ++ pq_data (80) ++ sweep_threshold (2)
-- If the first 32 bytes of pq_data are zero, the request is a consolidation and the other 48 are the BLS public key of
-- its target. Otherwise it is a registration, and the first 40 are the PQ public key.
--
-- VALIDATOR_PQ_REGISTRATION_CONTRACT is the address of the contract, unset until the contract is deployed. Without it
-- no log matches, but the intervals still count as done. So after setting it, clear the intervals since the contract
-- was deployed. When replacing one address with another, first truncate int_validator_pq_registration_request_local on
-- the cluster too: a re-run only overwrites rows it produces again, so the old contract's rows would stay.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH records AS (
    SELECT block_number, transaction_hash, log_index, lower(substring(assumeNotNull(data), 3)) AS record
    FROM {{ index .dep "{{external}}" "canonical_execution_logs" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
        AND address = nullIf(lower('{{ default "" .env.VALIDATOR_PQ_REGISTRATION_CONTRACT }}'), '')
        AND length(data) = 2 + 2 * 150
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    r.block_number AS block_number,
    b.block_date_time AS block_date_time,
    r.transaction_hash AS transaction_hash,
    r.log_index AS log_index,
    concat('0x', substring(r.record, 1, 40)) AS source_address,
    concat('0x', substring(r.record, 41, 96)) AS validator_pubkey,
    if(substring(r.record, 137, 64) = repeat('0', 64), 'consolidation', 'registration') AS kind,
    if(kind = 'registration', concat('0x', substring(r.record, 137, 80)), '') AS pq_pubkey,
    if(kind = 'consolidation', concat('0x', substring(r.record, 201, 96)), '') AS target_pubkey,
    -- Big-endian, as https://github.com/ethereum/EIPs/pull/12998 defines the log
    reinterpretAsUInt16(reverse(unhex(substring(r.record, 297, 4)))) AS sweep_threshold
FROM records AS r
GLOBAL INNER JOIN (
    SELECT block_number, block_date_time
    FROM {{ index .dep "{{external}}" "canonical_execution_block" "helpers" "from" }} FINAL
    WHERE block_number BETWEEN {{ .bounds.start }} AND {{ .bounds.end }}
        AND meta_network_name = '{{ .env.NETWORK }}'
) AS b ON b.block_number = r.block_number
