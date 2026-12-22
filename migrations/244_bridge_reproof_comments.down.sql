ALTER TABLE fct_op_withdrawal_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `needs_reproof` 'Not finalized, and its latest proof can no longer finalize it: the chain stopped using its factory or L2OutputOracle, or its game was retired, blacklisted or not of the respected type';

ALTER TABLE fct_op_withdrawal ON CLUSTER '{cluster}'
    COMMENT COLUMN `needs_reproof` 'Not finalized, and its latest proof can no longer finalize it: the chain stopped using its factory or L2OutputOracle, or its game was retired, blacklisted or not of the respected type';

ALTER TABLE fct_bridge_withdrawal_daily_local ON CLUSTER '{cluster}'
    COMMENT COLUMN `reproving_count` 'Open withdrawals at the end of the day whose latest proof could no longer finalize them: its factory or L2OutputOracle retired or never listed, or its game retired, blacklisted or not of the respected type';

ALTER TABLE fct_bridge_withdrawal_daily ON CLUSTER '{cluster}'
    COMMENT COLUMN `reproving_count` 'Open withdrawals at the end of the day whose latest proof could no longer finalize them: its factory or L2OutputOracle retired or never listed, or its game retired, blacklisted or not of the respected type';
