---
table: fct_address_eth_balance
type: scheduled
schedule: "@every 1h"
tags:
  - execution
  - balance
dependencies:
  - "{{transformation}}.int_address_eth_balance_last_diff"
  - "{{transformation}}.int_address_eth_withdrawal_by_block"
---
-- Current ETH balance of every address holding at least 10 ETH, recomputed every hour.
--
-- An address's balance is its balance after its last diffed transaction plus the
-- withdrawals it received from that block on, since withdrawals are applied after
-- a block's transactions. Withdrawals after the diff head are left for the next run,
-- so every balance is as of as_of_block_number.
--
-- Addresses already in the table are recomputed too, so an address that drops below
-- 10 ETH gets its new balance instead of keeping a stale one.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
WITH
    (
        SELECT max(block_number)
        FROM {{ index .dep "{{transformation}}" "int_address_eth_balance_last_diff" "helpers" "from" }}
    ) AS head,
    toUInt256('10000000000000000000') AS floor_wei,
withdrawal_address AS (
    SELECT DISTINCT address
    FROM {{ index .dep "{{transformation}}" "int_address_eth_withdrawal_by_block" "helpers" "from" }}
),
last_diff AS (
    SELECT address, block_number, balance
    FROM {{ index .dep "{{transformation}}" "int_address_eth_balance_last_diff" "helpers" "from" }} FINAL
    WHERE balance >= floor_wei
        OR address GLOBAL IN (SELECT address FROM withdrawal_address)
        OR address GLOBAL IN (SELECT address FROM `{{ .self.database }}`.`{{ .self.table }}`)
),
withdrawn_since_last_diff AS (
    SELECT w.address AS address, sum(w.amount) AS amount
    FROM {{ index .dep "{{transformation}}" "int_address_eth_withdrawal_by_block" "helpers" "from" }} AS w FINAL
    -- An address with no diff gets block_number 0, so all its withdrawals count.
    GLOBAL LEFT JOIN last_diff AS d ON d.address = w.address
    WHERE w.block_number >= d.block_number AND w.block_number <= head
    GROUP BY address
)
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    head AS as_of_block_number,
    if(d.address != '', d.address, w.address) AS address,
    d.block_number AS last_diff_block_number,
    d.balance + w.amount AS balance
FROM last_diff AS d
GLOBAL FULL OUTER JOIN withdrawn_since_last_diff AS w ON d.address = w.address
WHERE balance >= floor_wei
    OR address GLOBAL IN (SELECT address FROM `{{ .self.database }}`.`{{ .self.table }}`)
SETTINGS
    join_algorithm = 'hash',
    parallel_distributed_insert_select = 0
