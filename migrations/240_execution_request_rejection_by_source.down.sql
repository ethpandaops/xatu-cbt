DROP TABLE IF EXISTS fct_execution_request_rejection_by_source_daily ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_execution_request_rejection_by_source_daily_local ON CLUSTER '{cluster}';

ALTER TABLE fct_execution_request_outcome_local ON CLUSTER '{cluster}'
    DROP PROJECTION IF EXISTS p_by_validator_index;
