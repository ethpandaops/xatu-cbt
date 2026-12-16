DROP TABLE IF EXISTS fct_slot_payload_outcome ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_slot_payload_outcome_local ON CLUSTER '{cluster}';

DROP TABLE IF EXISTS fct_block_arrival_by_node ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_block_arrival_by_node_local ON CLUSTER '{cluster}';

DROP TABLE IF EXISTS fct_gossipsub_message_by_node_by_topic_hourly ON CLUSTER '{cluster}';
DROP TABLE IF EXISTS fct_gossipsub_message_by_node_by_topic_hourly_local ON CLUSTER '{cluster}';
