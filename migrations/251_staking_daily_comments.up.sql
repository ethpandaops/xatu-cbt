-- The staking protocol daily rollups now end at the last day their sources reach instead of today.
--
-- Comments live on both the _local and the Distributed table, so both are updated.

ALTER TABLE fct_staking_protocol_rate_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol exchange rates per day, from each protocol''s first rate update to the latest rate update of any protocol, with 7 and 30 day APR';

ALTER TABLE fct_staking_protocol_rate_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol exchange rates per day, from each protocol''s first rate update to the latest rate update of any protocol, with 7 and 30 day APR';

ALTER TABLE fct_staking_protocol_withdrawal_queue_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol withdrawal queues per day, from each queue''s first request to the day of its protocol''s latest event: requests, finalizations and claims, and what was waiting for finalization at the end of the day';

ALTER TABLE fct_staking_protocol_withdrawal_queue_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol withdrawal queues per day, from each queue''s first request to the day of its protocol''s latest event: requests, finalizations and claims, and what was waiting for finalization at the end of the day';

ALTER TABLE fct_staking_protocol_flow_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol flows per day, from each protocol''s first flow to its latest: ETH deposited, withdrawal requests, finalizations and ETH paid out';

ALTER TABLE fct_staking_protocol_flow_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol flows per day, from each protocol''s first flow to its latest: ETH deposited, withdrawal requests, finalizations and ETH paid out';
