-- Restore the comments set in 240_staking_protocol.up.sql.

ALTER TABLE fct_staking_protocol_rate_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol exchange rates per day, from each protocol''s first rate update to today, with 7 and 30 day APR';

ALTER TABLE fct_staking_protocol_rate_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol exchange rates per day, from each protocol''s first rate update to today, with 7 and 30 day APR';

ALTER TABLE fct_staking_protocol_withdrawal_queue_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol withdrawal queues per day, from each queue''s first request to today: requests, finalizations and claims, and what was waiting for finalization at the end of the day';

ALTER TABLE fct_staking_protocol_withdrawal_queue_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol withdrawal queues per day, from each queue''s first request to today: requests, finalizations and claims, and what was waiting for finalization at the end of the day';

ALTER TABLE fct_staking_protocol_flow_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol flows per day, from each protocol''s first flow to today: ETH deposited, withdrawal requests, finalizations and ETH paid out';

ALTER TABLE fct_staking_protocol_flow_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Staking protocol flows per day, from each protocol''s first flow to today: ETH deposited, withdrawal requests, finalizations and ETH paid out';
