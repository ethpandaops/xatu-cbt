---
table: int_finalized_checkpoint_by_node
type: incremental
interval:
  type: slot
  max: 50000
fill:
  # Beacon nodes report an epoch finalized about 767s after it starts, and some sentries
  # upload hours later. Six epochs keep 99% of reports, later ones are never counted.
  buffer: 2304
schedules:
  forwardfill: "@every 1m"
  backfill: "@every 30s"
tags:
  - epoch
  - finality
dependencies:
  # Head events keep the window moving while the chain is not finalizing, so the last
  # finalized epochs before a stall are written without waiting for finality to resume.
  - - "{{external}}.beacon_api_eth_v1_events_finalized_checkpoint"
    - "{{external}}.beacon_api_eth_v1_events_head"
---
-- Grandine sends its head block root as `block` and the checkpoint root as `state`
-- (grandinetech/grandine fork_choice_control/src/events.rs) in every release through 3.0.
-- Another client reporting either root decides which field holds the checkpoint, so a
-- release that fixes the order reads correctly. Without one, the version decides, so the
-- root does not depend on which reports reached the window.
INSERT INTO `{{ .self.database }}`.`{{ .self.table }}`
SELECT
    fromUnixTimestamp({{ .task.start }}) AS updated_date_time,
    epoch,
    epoch_start_date_time,
    meta_client_name,
    argMin(reported_root, event_date_time) AS block_root,
    uniqExact(reported_root) AS reported_block_root_count,
    min(event_date_time) AS first_event_date_time,
    argMin(execution_optimistic, event_date_time) AS execution_optimistic,
    argMin(meta_consensus_implementation, event_date_time) AS meta_consensus_implementation,
    argMin(meta_consensus_version, event_date_time) AS meta_consensus_version
FROM (
    SELECT
        epoch,
        epoch_start_date_time,
        meta_client_name,
        toString(if(
            meta_consensus_implementation = 'grandine' AND multiIf(
                has(other_client_roots, state), true,
                has(other_client_roots, block), false,
                (toUInt32OrZero(meta_consensus_version_major), toUInt32OrZero(meta_consensus_version_minor)) <= (3, 0)
            ),
            state,
            block
        )) AS reported_root,
        event_date_time,
        execution_optimistic,
        meta_consensus_implementation,
        meta_consensus_version
    FROM (
        SELECT
            epoch,
            epoch_start_date_time,
            meta_client_name,
            block,
            state,
            event_date_time,
            execution_optimistic,
            meta_consensus_implementation,
            meta_consensus_version,
            meta_consensus_version_major,
            meta_consensus_version_minor,
            groupUniqArrayIf(block, meta_consensus_implementation != 'grandine')
                OVER (PARTITION BY epoch_start_date_time) AS other_client_roots
        FROM {{ index .dep "{{external}}" "beacon_api_eth_v1_events_finalized_checkpoint" "helpers" "from" }}
        WHERE epoch_start_date_time BETWEEN fromUnixTimestamp({{ .bounds.start }}) AND fromUnixTimestamp({{ .bounds.end }})
            AND meta_network_name = '{{ .env.NETWORK }}'
    )
)
GROUP BY epoch, epoch_start_date_time, meta_client_name
SETTINGS parallel_distributed_insert_select = 0
