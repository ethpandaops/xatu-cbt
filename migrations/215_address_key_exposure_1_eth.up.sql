-- Comments live on both the _local and the Distributed table, so both are
-- updated. The Distributed table copies the column definitions at creation
-- time and does not inherit later changes to the local one.

ALTER TABLE int_address_eth_balance_seed_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Addresses that could have held at least 1 ETH or received a withdrawal by the end of the first day fct_address_eth_balance_daily wrote, gathered once so that day reads them once';

ALTER TABLE int_address_eth_balance_seed ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Addresses that could have held at least 1 ETH or received a withdrawal by the end of the first day fct_address_eth_balance_daily wrote, gathered once so that day reads them once';

ALTER TABLE fct_address_eth_balance_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'End-of-day ETH balance and key exposure of every address holding at least 1 ETH, and of every address that has received a beacon chain withdrawal';

ALTER TABLE fct_address_eth_balance_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'End-of-day ETH balance and key exposure of every address holding at least 1 ETH, and of every address that has received a beacon chain withdrawal';

ALTER TABLE fct_address_eth_balance_by_key_exposure_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Addresses holding at least 1 ETH and their combined balance per UTC day, key exposure and balance band';

ALTER TABLE fct_address_eth_balance_by_key_exposure_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `eth_tier` 'Lower bound of the balance band in ETH: 1, 10, 100, 1000, 10000 or 100000. Each band runs up to the next';

ALTER TABLE fct_address_eth_balance_by_key_exposure_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Addresses holding at least 1 ETH and their combined balance per UTC day, key exposure and balance band';

ALTER TABLE fct_address_eth_balance_by_key_exposure_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `eth_tier` 'Lower bound of the balance band in ETH: 1, 10, 100, 1000, 10000 or 100000. Each band runs up to the next';

ALTER TABLE fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Addresses that held at least 1 ETH at the end of a UTC day or the day before, by how their key exposure changed over the day';

ALTER TABLE fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `from_key_exposure` 'Key exposure at the end of the day before: contract, signed, never_signed, or below_1_eth when the address held less than 1 ETH';

ALTER TABLE fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `balance_before` 'Their combined balance in wei at the end of the day before, counting only balances of at least 1 ETH';

ALTER TABLE fct_address_key_exposure_transition_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `balance_after` 'Their combined balance in wei at the end of the day, counting only balances of at least 1 ETH';

ALTER TABLE fct_address_key_exposure_transition_daily ON CLUSTER '{cluster}'
    MODIFY COMMENT 'Addresses that held at least 1 ETH at the end of a UTC day or the day before, by how their key exposure changed over the day';

ALTER TABLE fct_address_key_exposure_transition_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `from_key_exposure` 'Key exposure at the end of the day before: contract, signed, never_signed, or below_1_eth when the address held less than 1 ETH';

ALTER TABLE fct_address_key_exposure_transition_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `balance_before` 'Their combined balance in wei at the end of the day before, counting only balances of at least 1 ETH';

ALTER TABLE fct_address_key_exposure_transition_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `balance_after` 'Their combined balance in wei at the end of the day, counting only balances of at least 1 ETH';
