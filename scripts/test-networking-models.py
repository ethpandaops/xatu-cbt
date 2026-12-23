"""Render isolated fixtures for the real incremental inserts.

Run from the repository root with
python3 scripts/test-networking-models.py | clickhouse local --multiquery
"""

import re
from pathlib import Path


def render(name, task=7300, bounds=(3612, 3700)):
    """Use a short window inside an hour, with a canonical child beyond the end."""
    header, sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[1:]
    # CBT can only render inputs the header declares.
    declared = set(re.findall(r'"\{\{\w+\}\}\.(\w+)"', header))
    missing = set(re.findall(r'{{ index .dep "{{\w+}}" "(\w+)"', sql)) - declared
    if missing:
        raise ValueError(f"{name} reads undeclared inputs {sorted(missing)}")
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', sql)
    sql = sql.replace('`{{ .self.database }}`.`{{ .self.table }}`', name)
    sql = sql.replace('{{ .env.NETWORK }}', 'hoodi').replace('{{ .task.start }}', str(task))
    sql = sql.replace('{{ .bounds.start }}', str(bounds[0])).replace('{{ .bounds.end }}', str(bounds[1]))
    return sql.rstrip()


def model(name, task=7300, bounds=(3612, 3700)):
    print(render(name, task, bounds) + ';')


def guard_waits(scenario):
    """Run the outcome guard with its condition inverted, so a guard that lets this window through fails."""
    guard = render("fct_slot_payload_outcome").split(';')[0]
    match = re.fullmatch(r"(.*)SELECT throwIf\((.*),\s*('[^']*')\s*\)", guard, re.S)
    print(f"{match[1]}SELECT throwIf(NOT ({match[2]}), 'The guard let a window through: {scenario}');")


def dependencies(name):
    """Required inputs from a model's header, without a YAML parser. OR group members are indented."""
    header = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[1]
    return set(re.findall(r'^  - "\{\{\w+\}\}\.(\w+)"$', header, re.M))


def source(name, columns):
    key = ", ".join(column.split()[0] for column in columns.split(","))
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree "
          f"ORDER BY ({key}) SETTINGS allow_nullable_key=1;")


def target(name):
    # Exercise the migration's column order, types and replacement key without a cluster.
    marker = re.compile(rf"CREATE TABLE {name}_local ON CLUSTER '\{{cluster\}}'\s*\(", re.I)
    migration = next(text for text in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker.search(text))
    ddl = marker.split(migration)[1]
    columns, engine = re.split(r"\)\s*ENGINE", ddl, maxsplit=1)
    key = re.search(r"ORDER BY\s+(\([^()]*\)|.+)", engine)[1]
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};")


def alter(name, migration):
    """Apply a later migration's change to a table that target() created."""
    text = next(Path("migrations").glob(f"*_{migration}.up.sql")).read_text()
    print(re.search(rf"ALTER TABLE {name}_local .*?;", text, re.S)[0].replace("_local ON CLUSTER '{cluster}'", ""))


def seconds(path, key):
    match = re.search(rf"^\s*{key}: (\d+)", Path(f"models/{path}.sql").read_text(), re.M)
    return int(match[1])


# The integration harness sets external lags to zero. Check the production schedule here.
# Payload attestations trail canonical blocks by the difference in lag. With an epoch of
# drift between the two Cannon iterators and the child's slot on top, the guard rarely
# has to wait. The guard, not the buffer, keeps an early window from writing null votes.
blocks = seconds("external/canonical_beacon_block", "lag")
votes = seconds("external/canonical_beacon_block_payload_attestation", "lag")
if seconds("transformations/fct_slot_payload_outcome", "buffer") < votes - blocks + 384 + 12:
    raise ValueError("The outcome window outruns the included votes and successor bid")
# A root counts once a second beacon node reports it, which takes up to a minute.
if seconds("transformations/fct_block_arrival_by_node", "buffer") < 60:
    raise ValueError("The arrival window checks roots before slow beacon nodes report them")

# Required inputs gate the range and set where backfill starts. OR groups only extend it.
expected = {
    # Validating events bound the history, so stray old libp2p rows cannot pull it back.
    "fct_block_arrival_by_node": {"beacon_api_eth_v1_events_block_gossip"},
    # Every trace must reach an hour, so a missing trace never reads as zero events.
    "fct_gossipsub_message_by_node_by_topic_hourly": {
        "libp2p_deliver_message", "libp2p_duplicate_message", "libp2p_reject_message"},
    # Pre-Gloas networks have no payload events, so those only extend the range.
    "fct_block_head": {"beacon_api_eth_v2_beacon_block"},
    # Every scheduled proposal and every canonical block, before and after Gloas.
    "fct_slot_payload_outcome": {"fct_block_proposer", "int_block_canonical"},
    # The outcome table bounds the rollups, so they never backfill past its start.
    "fct_slot_payload_outcome_by_slot_in_epoch_daily": {"fct_slot_payload_outcome"},
    "fct_slot_payload_outcome_by_entity_daily": {"fct_slot_payload_outcome", "fct_block_proposer_by_entity"},
    "fct_block_payload_first_seen_by_slot_in_epoch_daily": {"fct_slot_payload_outcome", "fct_block_payload_first_seen_by_node"},
    "fct_block_payload_first_seen_histogram_by_builder_daily": {
        "fct_slot_payload_outcome", "fct_block_payload_first_seen_by_node"},
    "fct_block_first_seen_histogram_by_slot_in_epoch_daily": {"fct_block_first_seen_by_node", "fct_block_proposer"},
    "fct_block_first_seen_at_epoch_start": {
        "fct_block_first_seen_by_node", "fct_block_proposer", "fct_block_proposer_by_entity"},
    # Engine data starts later and has gaps, so it only extends the range.
    "fct_block_import_by_slot_in_epoch_daily": {
        "int_block_canonical", "fct_block_first_seen_by_node", "fct_head_first_seen_by_node"},
    # Head graffiti holds orphans only from late 2026, so it only extends the range.
    "int_slot_proposer_client": {"fct_slot_payload_outcome", "fct_block_graffiti"},
    "fct_slot_payload_outcome_by_client_daily": {"fct_slot_payload_outcome", "int_slot_proposer_client"},
    "fct_slot_payload_outcome_by_client_entity_daily": {
        "fct_slot_payload_outcome", "int_slot_proposer_client", "fct_block_proposer_by_entity"},
    # Probes are written as they arrive, so canonical blocks only extend the range.
    "int_custody_probe": {
        "libp2p_rpc_data_column_custody_probe", "libp2p_synthetic_heartbeat", "dim_block_blob_submitter"},
    "int_custody_probe_order_by_slot": {"int_custody_probe", "dim_block_blob_submitter"},
}
for name, inputs in expected.items():
    required = dependencies(name)
    if required != inputs:
        raise ValueError(f"{name} requires {sorted(required)}, expected {sorted(inputs)}")

slot = "slot UInt32, slot_start_date_time DateTime, epoch UInt32, epoch_start_date_time DateTime"
target("fct_slot_payload_outcome")
source("fct_block_proposer", slot + ", block_root Nullable(String), status String, proposer_validator_index UInt32")
source("int_block_canonical", "slot UInt32, slot_start_date_time DateTime, block_root String, block_version String")
source("canonical_beacon_block_execution_payload_bid", """
    slot UInt32, slot_start_date_time DateTime, block_root String, builder_index Nullable(UInt64),
    block_hash String, parent_block_root String, parent_block_hash String, meta_network_name String""")
source("int_block_payload_ptc_vote_canonical", """
    slot UInt32, slot_start_date_time DateTime, block_root String, ptc_validators UInt32,
    payload_present_votes UInt32, blob_data_available_votes UInt32""")
source("canonical_beacon_block_payload_attestation", "slot UInt32, slot_start_date_time DateTime, meta_network_name String")
# The first payload attestation and the first PTC row precede the window.
print("""
INSERT INTO fct_block_proposer VALUES
    (32,3612,1,3612,'a','canonical',3), (33,3624,1,3612,NULL,'missed',4),
    (34,3636,1,3612,'b','orphaned',5), (35,3648,1,3612,'c','canonical',6),
    (36,3660,1,3612,'d','canonical',7), (37,3672,1,3612,'e','canonical',8);
INSERT INTO int_block_canonical VALUES
    (32,3612,'a','fulu'), (35,3648,'c','gloas'), (36,3660,'d','gloas'), (37,3672,'e','gloas');
INSERT INTO canonical_beacon_block_execution_payload_bid VALUES
    (35,3648,'c',42,'cc','a','aa','hoodi'), (36,3660,'d',NULL,'dd','c','aa','hoodi'),
    (37,3672,'e',NULL,'ee','unlinked','dd','hoodi'), (41,3720,'f',1,'ff','e','ee','hoodi');
INSERT INTO int_block_payload_ptc_vote_canonical VALUES
    (30,3552,'z',500,500,500), (35,3648,'c',512,512,512), (36,3660,'d',400,400,400), (37,3672,'e',0,0,0);
-- Another root at the orphan's slot must not lend it a bid or votes.
INSERT INTO canonical_beacon_block_execution_payload_bid VALUES (34,3636,'x',9,'xx','a','aa','hoodi');
INSERT INTO int_block_payload_ptc_vote_canonical VALUES (34,3636,'x',300,300,300);
INSERT INTO canonical_beacon_block_payload_attestation VALUES
    (20,3420,'sepolia'), (31,3564,'hoodi'), (36,3660,'hoodi'), (37,3672,'hoodi');
""")
model("fct_slot_payload_outcome")
print("""
SELECT throwIf(count() != 6
    OR countIf(slot = 32 AND payload_outcome = 'full' AND isNull(builder_index)) != 1
    OR countIf(slot IN (33,34) AND payload_outcome = 'missed' AND isNull(builder_index) AND isNull(ptc_validators)) != 2
    OR countIf(slot = 35 AND payload_outcome = 'empty' AND builder_index = 42 AND payload_present_votes = 512) != 1
    OR countIf(slot = 36 AND payload_outcome = 'unknown') != 1
    OR countIf(slot = 37 AND payload_outcome = 'full' AND is_self_build AND builder_index = 0
               AND ptc_validators = 0) != 1,
    'Wrong outcome for a linked or unlinked bid, missed proposal or cross-window child')
FROM fct_slot_payload_outcome FINAL;
SET mutations_sync = 2;
ALTER TABLE canonical_beacon_block_execution_payload_bid DELETE WHERE slot IN (34, 41);
ALTER TABLE int_block_payload_ptc_vote_canonical DELETE WHERE slot = 34;
""")
guard_waits("no canonical bid after the last Gloas block")
print("""
INSERT INTO canonical_beacon_block_execution_payload_bid VALUES (41,3720,'f',1,'ff','e','ee','hoodi');
ALTER TABLE int_block_payload_ptc_vote_canonical DELETE WHERE slot = 37;
""")
guard_waits("the PTC table has not reached the newest Gloas block")
# A block the PTC table skipped once it was past keeps null votes and holds nothing back.
print("""
INSERT INTO int_block_payload_ptc_vote_canonical VALUES (37,3672,'e',0,0,0);
ALTER TABLE int_block_payload_ptc_vote_canonical DELETE WHERE slot = 35;
""")
model("fct_slot_payload_outcome", task=7400)
print("""
SELECT throwIf(countIf(slot = 35 AND payload_outcome = 'empty' AND isNull(ptc_validators)) != 1
    OR countIf(slot = 36 AND ptc_validators = 400) != 1,
    'A PTC row skipped below the PTC head should leave null votes without holding back the window')
FROM fct_slot_payload_outcome FINAL;
ALTER TABLE int_block_payload_ptc_vote_canonical DELETE WHERE slot = 30;
""")
guard_waits("the PTC backfill has not reached the first attested Gloas block in range")
# Gloas blocks before the first included payload attestation keep null votes.
print("""
ALTER TABLE canonical_beacon_block_payload_attestation DELETE WHERE slot = 31;
""")
model("fct_slot_payload_outcome", task=7500)
print("""
SELECT throwIf(countIf(slot = 35 AND isNull(ptc_validators)) != 1 OR countIf(slot = 36 AND ptc_validators = 400) != 1,
    'Fork blocks before the first payload attestation should keep null votes without holding back the window')
FROM fct_slot_payload_outcome FINAL;
ALTER TABLE canonical_beacon_block_payload_attestation DELETE WHERE meta_network_name = 'hoodi';
INSERT INTO canonical_beacon_block_payload_attestation VALUES (41,3720,'hoodi');
""")
# A window whose Gloas blocks all precede the first attestation runs with null votes.
model("fct_slot_payload_outcome", task=7600)

# The epoch boundary rollups count the outcomes above: slot 32 full, 33 missed, 34 orphaned,
# 35 empty, 36 unknown and 37 full. Slot 64 is an empty at the next epoch's first slot,
# outside the window but on the same day, which the rollups recount in full.
target("fct_slot_payload_outcome_by_slot_in_epoch_daily")
target("fct_slot_payload_outcome_by_entity_daily")
source("fct_block_proposer_by_entity", "slot UInt32, slot_start_date_time DateTime, organisation String, operator_organisation String")
print("""
INSERT INTO fct_slot_payload_outcome (updated_date_time, slot, slot_start_date_time, epoch, epoch_start_date_time,
    slot_in_epoch, block_root, proposal_status, payload_outcome)
VALUES (7600, 64, 3996, 2, 3996, 0, 'g', 'canonical', 'empty');
INSERT INTO fct_block_proposer_by_entity VALUES
    (32,3612,'lido','nimbus'), (34,3636,'lido','nimbus'), (35,3648,'lido','nimbus'),
    (36,3660,'rocketpool','rocketpool'), (37,3672,'lido','nimbus'), (64,3996,'lido','nimbus');
""")
model("fct_slot_payload_outcome_by_slot_in_epoch_daily", task=7700)
model("fct_slot_payload_outcome_by_entity_daily", task=7700)
print("""
SELECT throwIf(count() != 6
    OR countIf(slot_in_epoch = 0 AND slot_count = 2 AND block_count = 2 AND full_payload_count = 1 AND empty_payload_count = 1) != 1
    OR countIf(slot_in_epoch = 1 AND slot_count = 1 AND missed_slot_count = 1 AND block_count = 0) != 1
    OR countIf(slot_in_epoch = 2 AND slot_count = 1 AND orphaned_block_count = 1 AND block_count = 0 AND empty_payload_count = 0) != 1
    OR countIf(slot_in_epoch = 3 AND slot_count = 1 AND block_count = 1 AND empty_payload_count = 1) != 1
    OR countIf(slot_in_epoch = 4 AND slot_count = 1 AND block_count = 1 AND unknown_payload_count = 1) != 1
    OR countIf(slot_in_epoch = 5 AND slot_count = 1 AND block_count = 1 AND full_payload_count = 1) != 1,
    'Wrong per-position counts of full, empty and unknown payloads, orphans or misses')
FROM fct_slot_payload_outcome_by_slot_in_epoch_daily FINAL;

SELECT throwIf(count() != 4
    OR countIf(slot_in_epoch_group = '0' AND organisation = 'lido' AND operator_organisation = 'nimbus'
               AND slot_count = 2 AND full_payload_count = 1 AND empty_payload_count = 1) != 1
    OR countIf(slot_in_epoch_group = '1' AND organisation = 'unknown' AND operator_organisation = 'unknown'
               AND slot_count = 1 AND missed_slot_count = 1) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND organisation = 'lido' AND slot_count = 3 AND block_count = 2
               AND orphaned_block_count = 1 AND empty_payload_count = 1 AND full_payload_count = 1) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND organisation = 'rocketpool' AND slot_count = 1 AND unknown_payload_count = 1) != 1,
    'Wrong per-entity counts, or a proposer without attribution is not unknown')
FROM fct_slot_payload_outcome_by_entity_daily FINAL;
SET mutations_sync = 2;
ALTER TABLE fct_block_proposer_by_entity DELETE WHERE slot = 36;
INSERT INTO fct_block_proposer_by_entity VALUES (36,3660,'lido','nimbus');
""")
# A redone attribution moves slot 36 to another entity, and the recount zeroes its old key.
model("fct_slot_payload_outcome_by_entity_daily", task=7800)
print("""
SELECT throwIf(count() != 4
    OR countIf(organisation = 'rocketpool' AND slot_count + block_count + unknown_payload_count = 0) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND organisation = 'lido' AND slot_count = 4 AND unknown_payload_count = 1) != 1,
    'A recount must zero the key a slot left and count it under its new entity')
FROM fct_slot_payload_outcome_by_entity_daily FINAL;
""")

# Payload envelopes time delivered external-builder payloads only: slot 37 is a self-build, slot 32 predates
# Gloas, and slot 35's payload went empty though nodes saw it. A payload's time is its median across nodes,
# so the group median of 'h' (1,200 ms) and 'j' (400 ms) is 800 ms, where a median over node rows would be 1,100.
target("fct_block_payload_first_seen_by_slot_in_epoch_daily")
source("fct_block_payload_first_seen_by_node",
       "slot_start_date_time DateTime, block_root String, meta_client_name String, seen_slot_start_diff UInt32, source String")
print("""
INSERT INTO fct_slot_payload_outcome (updated_date_time, slot, slot_start_date_time, epoch, epoch_start_date_time,
    slot_in_epoch, block_root, proposal_status, payload_outcome, is_self_build)
VALUES (7600, 38, 3684, 1, 3612, 6, 'h', 'canonical', 'full', false),
       (7600, 39, 3696, 1, 3612, 7, 'j', 'canonical', 'full', false),
       (7600, 96, 4380, 3, 4380, 0, 'i', 'canonical', 'full', false);
INSERT INTO fct_block_payload_first_seen_by_node VALUES
    (3648,'c','n1',5000,'beacon_api_eth_v1_events_execution_payload_gossip'),
    (3648,'c','n2',6000,'beacon_api_eth_v1_events_execution_payload_gossip'),
    (3684,'h','n1',1000,'beacon_api_eth_v1_events_execution_payload_gossip'),
    (3684,'h','n2',1200,'beacon_api_eth_v1_events_execution_payload_gossip'),
    (3684,'h','n3',1400,'beacon_api_eth_v1_events_execution_payload_gossip'),
    (3696,'j','n1',400,'beacon_api_eth_v1_events_execution_payload_gossip'),
    (4380,'i','n1',3000,'beacon_api_eth_v1_events_execution_payload_gossip'),
    (4380,'i','n2',100,'libp2p_gossipsub_execution_payload_envelope'),
    (3672,'e','n1',900,'beacon_api_eth_v1_events_execution_payload_gossip');
""")
model("fct_block_payload_first_seen_by_slot_in_epoch_daily", task=7900)
print("""
SELECT throwIf(count() != 2
    OR countIf(slot_in_epoch_group = '0' AND payload_count = 1 AND first_seen_p50_ms = 3000 AND empty_payload_count = 0) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND payload_count = 2 AND first_seen_p50_ms = 800
               AND empty_payload_count = 1 AND empty_seen_count = 1) != 1,
    'Payload times must take each delivered external payload once, from execution_payload_gossip, by its node median')
FROM fct_block_payload_first_seen_by_slot_in_epoch_daily FINAL;
""")

# The same payloads by builder. Builder 0 is a real builder and stays apart from self-builds, which also store 0.
# Slot 35's empty payload keeps its time, slot 36's payload was never reported and still counts as a block, and
# slots 32 and 64 have no bid. Medians land in 100 ms buckets: 'c' is 5,500 ms.
target("fct_block_payload_first_seen_histogram_by_builder_daily")
print("""
INSERT INTO fct_slot_payload_outcome (updated_date_time, slot, slot_start_date_time, epoch, epoch_start_date_time,
    slot_in_epoch, block_root, proposal_status, payload_outcome, builder_index, is_self_build)
VALUES (7601, 38, 3684, 1, 3612, 6, 'h', 'canonical', 'full', 42, false),
       (7601, 39, 3696, 1, 3612, 7, 'j', 'canonical', 'full', 0, false),
       (7601, 96, 4380, 3, 4380, 0, 'i', 'canonical', 'full', 7, false);
""")
model("fct_block_payload_first_seen_histogram_by_builder_daily", task=7900)
print("""
SELECT throwIf(count() != 6 OR sum(block_count) != 6
    OR countIf(slot_in_epoch_group = '2-31' AND NOT is_self_build AND builder_index = 42 AND payload_outcome = 'empty' AND is_seen AND bucket_lower_ms = 5500) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND NOT is_self_build AND builder_index = 42 AND payload_outcome = 'full' AND is_seen AND bucket_lower_ms = 1200) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND NOT is_self_build AND builder_index = 0 AND payload_outcome = 'full' AND is_seen AND bucket_lower_ms = 400) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND is_self_build AND builder_index = 0 AND payload_outcome = 'unknown' AND NOT is_seen AND bucket_lower_ms = 0) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND is_self_build AND builder_index = 0 AND payload_outcome = 'full' AND is_seen AND bucket_lower_ms = 900) != 1
    OR countIf(slot_in_epoch_group = '0' AND NOT is_self_build AND builder_index = 7 AND is_seen AND bucket_lower_ms = 3000) != 1,
    'Every Gloas block must count once, under its builder, outcome and the bucket of its payload''s node median')
FROM fct_block_payload_first_seen_histogram_by_builder_daily FINAL;
INSERT INTO fct_block_payload_first_seen_by_node VALUES
    (3660,'d','n1',12700,'beacon_api_eth_v1_events_execution_payload_gossip');
""")
# A late report moves slot 36 to the last bucket, and the recount zeroes its unseen key.
model("fct_block_payload_first_seen_histogram_by_builder_daily", task=7950)
print("""
SELECT throwIf(count() != 7 OR sum(block_count) != 6
    OR countIf(payload_outcome = 'unknown' AND NOT is_seen AND block_count = 0) != 1
    OR countIf(payload_outcome = 'unknown' AND is_seen AND bucket_lower_ms = 12000 AND block_count = 1) != 1,
    'A recount must zero the bucket a payload left, and hold times past 12 s in the last bucket')
FROM fct_block_payload_first_seen_histogram_by_builder_daily FINAL;
""")

# Import times per receiving client: tysm counts as prysm, grandine's block_gossip fires after import, and
# teku's and lighthouse's head events for a Gloas block, or one of a later fork, do not mark import. A libp2p arrival must not stand in
# for block_gossip, orphan 'b' is not canonical, and newPayload splits arrival and head only before Gloas.
target("fct_block_import_by_slot_in_epoch_daily")
source("fct_block_first_seen_by_node", """slot UInt32, slot_start_date_time DateTime, block_root String,
    meta_client_name String, meta_consensus_implementation String, seen_slot_start_diff UInt32, source String""")
source("fct_head_first_seen_by_node",
       "slot_start_date_time DateTime, block_root String, meta_client_name String, seen_slot_start_diff UInt32")
source("int_engine_new_payload", """slot_start_date_time DateTime, block_root String, meta_client_name String,
    requested_date_time DateTime64(3), duration_ms UInt64, status String""")
print("""
INSERT INTO int_block_canonical VALUES (64,3996,'g','gloas'), (65,4008,'m','heze');
INSERT INTO fct_block_first_seen_by_node VALUES
    (32,3612,'a','p1','prysm',100,'beacon_api_eth_v1_events_block_gossip'),
    (32,3612,'a','t1','tysm',200,'beacon_api_eth_v1_events_block_gossip'),
    (32,3612,'a','g1','grandine',50,'beacon_api_eth_v1_events_block_gossip'),
    (32,3612,'a','k1','teku',100,'beacon_api_eth_v1_events_block_gossip'),
    (32,3612,'a','l1','lighthouse',120,'beacon_api_eth_v1_events_block_gossip'),
    (35,3648,'c','k1','teku',100,'beacon_api_eth_v1_events_block_gossip'),
    (64,3996,'g','l1','lighthouse',100,'beacon_api_eth_v1_events_block_gossip'),
    (65,4008,'m','k1','teku',100,'beacon_api_eth_v1_events_block_gossip'),
    (36,3660,'d','p1','prysm',100,'beacon_api_eth_v1_events_block_gossip'),
    (36,3660,'d','p1','prysm',10,'libp2p_gossipsub_beacon_block'),
    (34,3636,'b','p1','prysm',100,'beacon_api_eth_v1_events_block_gossip');
INSERT INTO fct_head_first_seen_by_node VALUES
    (3612,'a','p1',400), (3612,'a','t1',300), (3612,'a','g1',51), (3612,'a','k1',250), (3612,'a','l1',220),
    (3648,'c','k1',2500), (3996,'g','l1',9500), (4008,'m','k1',3000), (3660,'d','p1',300), (3636,'b','p1',900);
INSERT INTO int_engine_new_payload VALUES
    (3612,'a','p1',toDateTime64(3612.150,3),50,'VALID'), (3612,'a','t1',toDateTime64(3612.220,3),70,'INVALID'),
    (3660,'d','p1',toDateTime64(3660.600,3),40,'VALID');
""")
model("fct_block_import_by_slot_in_epoch_daily", task=8000)
print("""
SELECT throwIf(count() != 4
    OR countIf(slot_in_epoch_group = '0' AND consensus_client = 'prysm' AND observation_count = 2 AND block_to_head_p50_ms = 200
               AND new_payload_observation_count = 1 AND new_payload_p50_ms = 50 AND split_observation_count = 1
               AND arrival_to_new_payload_p50_ms = 50 AND new_payload_to_head_p50_ms = 200) != 1
    OR countIf(slot_in_epoch_group = '0' AND consensus_client = 'teku' AND observation_count = 1 AND block_to_head_p50_ms = 150) != 1
    OR countIf(slot_in_epoch_group = '0' AND consensus_client = 'lighthouse' AND observation_count = 1 AND block_to_head_p50_ms = 100) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND consensus_client = 'prysm' AND observation_count = 1 AND block_to_head_p50_ms = 200
               AND new_payload_p50_ms = 40 AND split_observation_count = 0 AND isNull(arrival_to_new_payload_p50_ms)) != 1,
    'Wrong import times, or a left-out client, orphan, libp2p arrival or Gloas split got counted')
FROM fct_block_import_by_slot_in_epoch_daily FINAL;
""")

# Block arrivals at the first slot of an epoch, and every block's bucket. Slot 32's 'a' takes its median from five
# block_gossip nodes, 'd' ignores its libp2p arrival, and the median 1,199.5 ms of 'e' rounds into the 1,200 ms
# bucket. Orphan 'g' at slot 64 is past 12 s, outside the first window but on the same day.
target("fct_block_first_seen_at_epoch_start")
target("fct_block_first_seen_histogram_by_slot_in_epoch_daily")
print("""
INSERT INTO fct_block_proposer VALUES (64,3996,2,3996,'g','orphaned',9), (96,4380,3,4380,'i','canonical',10);
INSERT INTO fct_block_first_seen_by_node VALUES
    (64,3996,'g','n2','prysm',15000,'beacon_api_eth_v1_events_block_gossip'),
    (64,3996,'g','n3','prysm',14000,'beacon_api_eth_v1_events_block_gossip'),
    (96,4380,'i','n2','prysm',700,'beacon_api_eth_v1_events_block_gossip'),
    (96,4380,'i','n3','prysm',90,'beacon_api_eth_v1_events_block'),
    (37,3672,'e','n2','prysm',1199,'beacon_api_eth_v1_events_block_gossip'),
    (37,3672,'e','n3','prysm',1200,'beacon_api_eth_v1_events_block_gossip');
""")
model("fct_block_first_seen_at_epoch_start", task=8000)
print("""
SELECT throwIf(count() != 1 OR countIf(slot = 32 AND epoch = 1 AND operator_organisation = 'nimbus' AND proposer_validator_index = 3
               AND proposal_status = 'canonical' AND node_count = 5 AND first_seen_p50_ms = 100) != 1,
    'The window holds one epoch start, timed by its node median')
FROM fct_block_first_seen_at_epoch_start FINAL;
""")
model("fct_block_first_seen_at_epoch_start", task=8001, bounds=(3612, 4400))
print("""
SELECT throwIf(count() != 3
    OR countIf(slot = 64 AND proposal_status = 'orphaned' AND operator_organisation = 'nimbus' AND node_count = 3 AND first_seen_p50_ms = 14000) != 1
    OR countIf(slot = 96 AND operator_organisation = 'unknown' AND node_count = 1 AND first_seen_p50_ms = 700) != 1,
    'Epoch starts must keep orphans, their own time past 12 s, block_gossip nodes only and unattributed proposers')
FROM fct_block_first_seen_at_epoch_start FINAL;
""")
model("fct_block_first_seen_histogram_by_slot_in_epoch_daily", task=8000)
print("""
SELECT throwIf(count() != 6 OR sum(block_count) != 7
    OR countIf(slot_in_epoch_group = '0' AND proposal_status = 'canonical' AND bucket_lower_ms = 100 AND block_count = 1) != 1
    OR countIf(slot_in_epoch_group = '0' AND proposal_status = 'canonical' AND bucket_lower_ms = 700 AND block_count = 1) != 1
    OR countIf(slot_in_epoch_group = '0' AND proposal_status = 'orphaned' AND bucket_lower_ms = 12000 AND block_count = 1) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND proposal_status = 'orphaned' AND bucket_lower_ms = 100 AND block_count = 1) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND proposal_status = 'canonical' AND bucket_lower_ms = 100 AND block_count = 2) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND proposal_status = 'canonical' AND bucket_lower_ms = 1200 AND block_count = 1) != 1,
    'Every block must count once, in the bucket of its node median')
FROM fct_block_first_seen_histogram_by_slot_in_epoch_daily FINAL;
SELECT throwIf(count() != 3, 'Epoch starts and the slot-0 histogram must put a block in the same bucket')
FROM fct_block_first_seen_at_epoch_start AS e FINAL
INNER JOIN fct_block_first_seen_histogram_by_slot_in_epoch_daily AS h FINAL
    ON h.day_start_date = toDate(e.slot_start_date_time) AND h.proposal_status = e.proposal_status
    AND h.bucket_lower_ms = least(intDiv(e.first_seen_p50_ms, 100) * 100, 12000)
WHERE h.slot_in_epoch_group = '0' AND h.block_count > 0;
ALTER TABLE fct_block_proposer DELETE WHERE slot = 64;
INSERT INTO fct_block_proposer VALUES (64,3996,2,3996,'g','canonical',9);
""")
# Slot 64's block turns canonical, and the recount zeroes its orphaned key.
model("fct_block_first_seen_histogram_by_slot_in_epoch_daily", task=8010)
print("""
SELECT throwIf(count() != 7 OR sum(block_count) != 7
    OR countIf(proposal_status = 'orphaned' AND bucket_lower_ms = 12000 AND block_count = 0) != 1
    OR countIf(slot_in_epoch_group = '0' AND proposal_status = 'canonical' AND bucket_lower_ms = 12000 AND block_count = 1) != 1,
    'A recount must zero the key a block left')
FROM fct_block_first_seen_histogram_by_slot_in_epoch_daily FINAL;
""")

# Clients from graffiti, in a window a year after epoch time so the 365-day lookback stays positive. Slot 3200's
# own graffiti beats its proposer's earlier client. Missed slot 3201 takes its proposer's latest earlier client,
# not a later one. Orphan 3202 names its client in the head graffiti. Canonical 3203 names none, so an earlier
# block stands in. Missed 3204's only named block is 18 s over 365 days old, though inside the lookup window, and
# orphan 3205's proposer never names one.
T0 = 100_000_000
DAY = 86_400
target("int_slot_proposer_client")
target("fct_slot_payload_outcome_by_client_daily")
target("fct_slot_payload_outcome_by_client_entity_daily")
for graffiti in ("fct_block_graffiti", "fct_block_graffiti_head"):
    source(graffiti, "slot_start_date_time DateTime, block_root String, proposer_index UInt32, consensus_client String")
print(f"""
INSERT INTO fct_slot_payload_outcome (updated_date_time, slot, slot_start_date_time, epoch, epoch_start_date_time,
    slot_in_epoch, proposer_validator_index, block_root, proposal_status, payload_outcome)
VALUES (7600, 3200, {T0}, 100, {T0}, 0, 10, 'p0', 'canonical', 'full'),
       (7600, 3201, {T0 + 12}, 100, {T0}, 1, 11, NULL, 'missed', 'missed'),
       (7600, 3202, {T0 + 24}, 100, {T0}, 2, 12, 'p2', 'orphaned', 'missed'),
       (7600, 3203, {T0 + 36}, 100, {T0}, 3, 13, 'p3', 'canonical', 'empty'),
       (7600, 3204, {T0 + 48}, 100, {T0}, 4, 14, NULL, 'missed', 'missed'),
       (7600, 3205, {T0 + 60}, 100, {T0}, 5, 15, 'p5', 'orphaned', 'missed');
INSERT INTO fct_block_graffiti VALUES
    ({T0}, 'p0', 10, 'lighthouse'), ({T0 - 5 * DAY}, 'o10', 10, 'teku'),
    ({T0 - 100 * DAY}, 'o11', 11, 'teku'), ({T0 + 90}, 'l11', 11, 'prysm'),
    ({T0 + 36}, 'p3', 13, 'unknown'), ({T0 - 30 * DAY}, 'o13', 13, 'lodestar'),
    ({T0 - 365 * DAY + 30}, 'o14', 14, 'prysm'),
    ({T0 - 10 * DAY}, 'o15', 15, 'unknown');
INSERT INTO fct_block_graffiti_head VALUES ({T0 + 24}, 'p2', 12, 'nimbus'), ({T0 + 60}, 'p5', 15, 'unknown');
INSERT INTO fct_block_proposer_by_entity VALUES
    (3200, {T0}, 'lido', 'kiln'), (3201, {T0 + 12}, 'lido', 'kiln'), (3203, {T0 + 36}, 'figment', 'figment');
""")
model("int_slot_proposer_client", task=8100, bounds=(T0, T0 + 100))
print("""
SELECT throwIf(count() != 6
    OR countIf(slot = 3200 AND consensus_client = 'lighthouse' AND client_source = 'graffiti') != 1
    OR countIf(slot = 3201 AND consensus_client = 'teku' AND client_source = 'inferred') != 1
    OR countIf(slot = 3202 AND consensus_client = 'nimbus' AND client_source = 'graffiti') != 1
    OR countIf(slot = 3203 AND consensus_client = 'lodestar' AND client_source = 'inferred') != 1
    OR countIf(slot IN (3204, 3205) AND consensus_client = 'unknown' AND client_source = 'none') != 2,
    'A slot must take its own graffiti first, else its proposer''s latest earlier named client within 365 days')
FROM int_slot_proposer_client FINAL;
""")
model("fct_slot_payload_outcome_by_client_daily", task=8200, bounds=(T0, T0 + 100))
model("fct_slot_payload_outcome_by_client_entity_daily", task=8200, bounds=(T0, T0 + 100))
print("""
SELECT throwIf(count() != 5 OR sum(slot_count) != 6
    OR countIf(slot_in_epoch_group = '0' AND consensus_client = 'lighthouse' AND client_source = 'graffiti' AND full_payload_count = 1) != 1
    OR countIf(slot_in_epoch_group = '1' AND consensus_client = 'teku' AND client_source = 'inferred' AND missed_slot_count = 1) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND consensus_client = 'lodestar' AND client_source = 'inferred' AND empty_payload_count = 1) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND consensus_client = 'unknown' AND client_source = 'none'
               AND slot_count = 2 AND missed_slot_count = 1 AND orphaned_block_count = 1) != 1,
    'Wrong per-client counts, or a slot without a client is not kept as unknown')
FROM fct_slot_payload_outcome_by_client_daily FINAL;

SELECT throwIf(count() != 5
    OR countIf(slot_in_epoch_group = '0' AND consensus_client = 'lighthouse' AND operator_organisation = 'kiln' AND slot_count = 1) != 1
    OR countIf(slot_in_epoch_group = '1' AND consensus_client = 'teku' AND operator_organisation = 'kiln' AND missed_slot_count = 1) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND consensus_client = 'nimbus' AND operator_organisation = 'unknown' AND orphaned_block_count = 1) != 1
    OR countIf(slot_in_epoch_group = '2-31' AND consensus_client = 'unknown' AND operator_organisation = 'unknown' AND slot_count = 2) != 1,
    'Wrong per-client and operator counts')
FROM fct_slot_payload_outcome_by_client_entity_daily FINAL;
""")

# A probe carries the submitters of the payload its slot landed with. Slot 280 is the last Fulu block. From Gloas on,
# slot 281 landed with its payload, 282 landed without one, and 283's block was reorged out, so it has no canonical
# block. Slot 284 is the next payload, at the height 282 and 283 would have had. The sepolia row must not match.
target("int_custody_probe")
target("dim_block_blob_submitter")
source("canonical_beacon_block", """
    slot UInt32, slot_start_date_time DateTime, block_version String, execution_payload_block_number Nullable(UInt32),
    execution_payload_blob_gas_used Nullable(UInt64), meta_network_name String""")
source("libp2p_rpc_data_column_custody_probe", """
    event_date_time DateTime64(3), slot UInt32, slot_start_date_time DateTime, column_index UInt64,
    peer_id_unique_key Int64, result String, response_time_ms Int32, error Nullable(String), meta_client_name String,
    meta_client_version String, meta_client_implementation String, meta_client_os String, meta_client_geo_city String,
    meta_client_geo_country String, meta_client_geo_country_code String, meta_client_geo_continent_code String,
    meta_client_geo_longitude Nullable(Float64), meta_client_geo_latitude Nullable(Float64),
    meta_client_geo_autonomous_system_number Nullable(UInt32),
    meta_client_geo_autonomous_system_organization Nullable(String), meta_network_name String""")
source("libp2p_synthetic_heartbeat", """
    event_date_time DateTime64(3), remote_peer_id_unique_key Int64, meta_network_name String,
    remote_agent_implementation String, remote_agent_version String, remote_agent_platform String,
    remote_geo_city String, remote_geo_country String, remote_geo_country_code String,
    remote_geo_continent_code String, remote_geo_longitude Nullable(Float64), remote_geo_latitude Nullable(Float64),
    remote_geo_autonomous_system_number Nullable(UInt32),
    remote_geo_autonomous_system_organization Nullable(String)""")
print("""
INSERT INTO canonical_beacon_block VALUES
    (280,3360,'fulu',500,131072,'hoodi'), (281,3372,'gloas',501,393216,'hoodi'), (282,3384,'gloas',NULL,NULL,'hoodi'),
    (284,3408,'gloas',502,131072,'hoodi'), (282,3384,'gloas',500,131072,'sepolia'), (283,3396,'gloas',500,131072,'sepolia');
INSERT INTO dim_block_blob_submitter VALUES
    (3600,500,'0x50',0,'0xa',['h1'],'Base'),
    (3600,501,'0x52',7,'0xb',['h4'],'Taiko'), (3600,501,'0x51',3,'0xa',['h2','h3'],'Base'),
    (3600,502,'0x53',0,'0xc',['h5'],'Scroll');
INSERT INTO libp2p_rpc_data_column_custody_probe
    (event_date_time, slot, slot_start_date_time, column_index, peer_id_unique_key, result, meta_network_name)
SELECT toDateTime64(3650,3), number + 280, number * 12 + 3360, 5, 1, 'success', 'hoodi' FROM numbers(5);
""")
model("int_custody_probe")
print("""
SELECT throwIf(count() != 5
    OR countIf(slot = 280 AND blob_submitters = ['Base']) != 1
    OR countIf(slot = 281 AND blob_submitters = ['Base', 'Base', 'Taiko']) != 1
    OR countIf(slot IN (282, 283) AND empty(blob_submitters)) != 2
    OR countIf(slot = 284 AND blob_submitters = ['Scroll']) != 1,
    'A probe must name one submitter per blob of the payload its slot landed with, and none without a payload')
FROM int_custody_probe FINAL;
""")

# Probes that ran before Cannon delivered their block are named by a later run's second pass, in both tables.
target("int_custody_probe_order_by_slot")


def submitter_pass(end):
    """The second pass of int_custody_probe_order_by_slot, for a run that ends at end."""
    text = Path("models/transformations/int_custody_probe_order_by_slot.sql").read_text()
    body = re.search(r'{{- range \$table := list "int_custody_probe" \.self\.table }}\n(.*?){{- end }}', text, re.S)[1]
    body = body.replace("$.", ".")
    # Both tables keep a row on the shard that int_custody_probe's sharding key picks.
    migration = Path("migrations/034_int_custody_probe.up.sql").read_text()
    key = re.sub(r"\s+", "", re.search(r"cityHash64\(([^)]*)\)", migration)[1]).replace("`", "").replace(",", ", ")
    for table in ("int_custody_probe", "int_custody_probe_order_by_slot"):
        sql = body.replace("{{ $table }}", table)
        sql = sql.replace("FUNCTION\n  cluster('{{ .clickhouse.cluster }}', `{{ .self.database }}`.`" + table
                          + "{{ .clickhouse.local_suffix }}`, cityHash64(" + key + "))", table)
        sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
        sql = sql.replace("`{{ .self.database }}`.`" + table + "`", table)
        sql = sql.replace("{{ .env.NETWORK }}", "hoodi").replace("{{ .task.start }}", str(end + 30))
        sql = sql.replace("{{ .bounds.end }}", str(end))
        if "{{" in sql:
            raise ValueError("The second pass has template syntax this check cannot render")
        print(sql)


# Slots 290 to 295 were probed first. Then 290's submitters arrived, one of 291's two did, 292 has no blobs, 293 was
# reorged out, and 294's arrived more than a day before the pass. Slot 295 was named from one of its two rows.
LATE = 2_000_000
print(f"""
INSERT INTO int_custody_probe_order_by_slot (updated_date_time, probe_date_time, slot, slot_start_date_time,
    peer_id_unique_key, result, column_indices, blob_submitters, response_time_ms)
SELECT {LATE - 100}, {LATE - 130}, number + 290, {LATE - 200} + number * 12, 1, 'success', [5],
    if(number = 5, ['Base'], []), 42 FROM numbers(6);
INSERT INTO int_custody_probe SELECT * FROM int_custody_probe_order_by_slot;
INSERT INTO canonical_beacon_block VALUES
    (290,{LATE - 200},'gloas',600,262144,'hoodi'), (291,{LATE - 188},'gloas',601,262144,'hoodi'),
    (292,{LATE - 176},'gloas',602,0,'hoodi'), (293,{LATE - 164},'gloas',600,262144,'sepolia'),
    (294,{LATE - 152},'gloas',604,131072,'hoodi'), (295,{LATE - 140},'gloas',605,262144,'hoodi');
INSERT INTO dim_block_blob_submitter VALUES
    ({LATE + 800},600,'0x61',4,'0xb',['h2'],'Taiko'), ({LATE + 800},600,'0x60',1,'0xa',['h1'],'Base'),
    ({LATE + 800},601,'0x62',0,'0xa',['h3'],'Base'), ({LATE - 90000},604,'0x63',0,'0xa',['h4'],'Base'),
    ({LATE + 800},605,'0x64',0,'0xa',['h5'],'Base'), ({LATE + 800},605,'0x65',1,'0xa',['h6'],'Base');
""")
submitter_pass(LATE + 900)
for table in ("int_custody_probe", "int_custody_probe_order_by_slot"):
    print(f"""
SELECT throwIf(count() != 6
    OR countIf(slot = 290 AND blob_submitters = ['Base', 'Taiko'] AND response_time_ms = 42 AND column_indices = [5]) != 1
    OR countIf(slot = 295 AND blob_submitters = ['Base', 'Base']) != 1,
    '{table} must name a probe once its block has arrived, and keep the rest of the row')
FROM {table} FINAL WHERE slot >= 290;
SELECT throwIf(countIf(slot IN (291, 292, 293) AND empty(blob_submitters)) != 3,
    '{table} must not name a probe from part of a block, a block without blobs or another network')
FROM {table} FINAL WHERE slot >= 290;
SELECT throwIf(countIf(updated_date_time = {LATE + 930}) != 2, '{table} must only get the rows that were wrong')
FROM {table} WHERE slot >= 290;
""")
# The rest of 291 arrives between the two inserts of a pass, so only the by-slot table gets it then.
print(f"""
INSERT INTO dim_block_blob_submitter VALUES ({LATE + 1000},601,'0x66',1,'0xb',['h7'],'Taiko');
INSERT INTO int_custody_probe_order_by_slot SELECT * REPLACE (fromUnixTimestamp({LATE + 1010}) AS updated_date_time,
    ['Base', 'Taiko'] AS blob_submitters) FROM int_custody_probe FINAL WHERE slot = 291;
""")
submitter_pass(LATE + 1200)
print(f"""
SELECT throwIf(countIf(updated_date_time = {LATE + 1230}) != 1
    OR countIf(slot = 291 AND blob_submitters = ['Base', 'Taiko'] AND updated_date_time = {LATE + 1230}) != 1,
    'A later pass must name the int_custody_probe rows an earlier one missed, and nothing else')
FROM int_custody_probe WHERE slot >= 290;
SELECT throwIf(countIf(updated_date_time = {LATE + 1230}) != 0, 'A later pass must not write a row that is right')
FROM int_custody_probe_order_by_slot WHERE slot >= 290;
""")

target("fct_gossipsub_message_by_node_by_topic_hourly")
for kind in ("deliver", "duplicate", "reject"):
    source(f"libp2p_{kind}_message", """
        event_date_time DateTime64(3), meta_client_name String, topic_name String, topic_fork_digest_value String,
        peer_id_unique_key Int64, message_id String, message_size UInt32, meta_network_name String, local_delivery Bool""")
print("""
INSERT INTO libp2p_deliver_message VALUES
    (toDateTime64(3601,3),'a','bid','f',1,'msg',15,'hoodi',0), (toDateTime64(7200,3),'a','bid','f',1,'next',15,'hoodi',0),
    (toDateTime64(3620,3),'a','bid','f',1,'foreign',65,'sepolia',0), (toDateTime64(3620,3),'a','bid','f',1,'local',65,'hoodi',1),
    (toDateTime64(3620,3),'b','bid','f',1,'msg',15,'hoodi',0), (toDateTime64(3620,3),'a','bid','g',1,'msg',15,'hoodi',0);
INSERT INTO libp2p_duplicate_message VALUES
    (toDateTime64(3650,3),'a','bid','f',2,'msg',15,'hoodi',0), (toDateTime64(3660,3),'a','bid','f',0,'',15,'hoodi',0);
""")
model("fct_gossipsub_message_by_node_by_topic_hourly")
print("INSERT INTO libp2p_reject_message VALUES (toDateTime64(7199,3),'a','bid','f',2,'bad',17,'hoodi',0);")
model("fct_gossipsub_message_by_node_by_topic_hourly", task=7600)
print("""
SELECT throwIf(count() != 3 OR sum(delivered_count) != 3 OR sum(duplicate_count) != 2 OR sum(rejected_count) != 1
    OR sum(delivered_bytes) != 45 OR sum(duplicate_bytes) != 30 OR sum(rejected_bytes) != 17
    OR countIf(meta_client_name = 'a' AND topic_fork_digest_value = 'f'
               AND unique_message_count = 2 AND unique_peer_count = 2 AND rejected_count = 1) != 1,
    'Wrong remote totals or duplicate rows after a late event')
FROM fct_gossipsub_message_by_node_by_topic_hourly FINAL;
""")

target("fct_block_arrival_by_node")
for name, root in {
    "libp2p_gossipsub_beacon_block": "block",
    "libp2p_gossipsub_execution_payload_envelope": "block_root",
    "libp2p_gossipsub_data_column_sidecar": "beacon_block_root",
    "beacon_api_eth_v1_events_block": "block",
    "beacon_api_eth_v1_events_block_gossip": "block",
    "beacon_api_eth_v1_events_execution_payload_gossip": "block_root",
    "beacon_api_eth_v1_events_data_column_sidecar": "block_root",
    "beacon_api_eth_v1_events_execution_payload_available": "block_root",
}.items():
    source(name, slot + f""", meta_client_name String, meta_network_name String, {root} FixedString(66),
           propagation_slot_start_diff UInt32, column_index UInt64""")
print("""
INSERT INTO beacon_api_eth_v1_events_block_gossip VALUES
    (32,3612,1,3612,'a','hoodi','0xabc',300,0), (32,3612,1,3612,'a','hoodi','0xbad',100,0),
    (32,3612,1,3612,'a','hoodi','',90,0), (32,3612,1,3612,'c','hoodi','',95,0);
INSERT INTO beacon_api_eth_v1_events_block VALUES
    (32,3612,1,3612,'b','hoodi','0xabc',310,0), (32,3612,1,3612,'a','hoodi','0xbad',110,0),
    (32,3612,1,3612,'b','hoodi','0xdef',300,0), (32,3612,1,3612,'c','hoodi','0xdef',320,0);
INSERT INTO libp2p_gossipsub_beacon_block VALUES
    (32,3612,1,3612,'a','hoodi','0xabc',200,0), (32,3612,1,3612,'a','hoodi','0xdef',175,0),
    (32,3612,1,3612,'a','hoodi','0xbad',110,0), (32,3612,1,3612,'a','hoodi','0xeee',125,0);
INSERT INTO libp2p_gossipsub_execution_payload_envelope VALUES
    (32,3612,1,3612,'a','hoodi','abc',255,0), (32,3612,1,3612,'b','hoodi','abc',300,0);
INSERT INTO libp2p_gossipsub_data_column_sidecar VALUES
    (32,3612,1,3612,'a','hoodi','abc',110,2), (32,3612,1,3612,'a','hoodi','abc',500,2),
    (32,3612,1,3612,'a','hoodi','abc',270,3);
INSERT INTO beacon_api_eth_v1_events_execution_payload_available VALUES
    (32,3612,1,3612,'a','hoodi','0xabc',700,0), (32,3612,1,3612,'a','hoodi','0xabc',900,0);
""")
model("fct_block_arrival_by_node")
print("""
SELECT throwIf(count() != 4 OR countIf(block_root = '0xdef') != 1 OR countIf(block_root = '0xabc') != 3
    OR countIf(payload_minus_block_ms = 55 AND first_column_minus_block_ms = -90
               AND last_column_seen_ms = 270 AND column_count = 2) != 1
    OR countIf(payload_available_ms = 700 AND block_seen_ms = 300) != 1
    OR countIf(payload_seen_ms = 300 AND isNull(block_seen_ms) AND isNull(payload_minus_block_ms)) != 1,
    'Unexpected root, source or arrival timing')
FROM fct_block_arrival_by_node FINAL;
""")

# fct_block_head across the fork: slot 100 is the last Fulu block, and Gloas blocks only name their payload once it is
# revealed. Slot 102's payload was run, but slot 103 built on its parent. Slot 104's was withheld, 107's was never run.
target("fct_block_head")
alter("fct_block_head", "block_head_nullable_block_number")
payload_columns = """
    execution_payload_block_hash Nullable(String), execution_payload_block_number Nullable(UInt32),
    execution_payload_fee_recipient Nullable(String), execution_payload_base_fee_per_gas Nullable(UInt128),
    execution_payload_blob_gas_used Nullable(UInt64), execution_payload_excess_blob_gas Nullable(UInt64),
    execution_payload_gas_limit Nullable(UInt64), execution_payload_gas_used Nullable(UInt64),
    execution_payload_state_root String, execution_payload_parent_hash String,
    execution_payload_transactions_count Nullable(UInt32), execution_payload_transactions_total_bytes Nullable(UInt32),
    execution_payload_transactions_total_bytes_compressed Nullable(UInt32)"""
print(f"""
DROP TABLE IF EXISTS beacon_api_eth_v2_beacon_block;
DROP TABLE IF EXISTS beacon_api_eth_v1_events_execution_payload;
DROP TABLE IF EXISTS execution_engine_new_payload;
CREATE TABLE beacon_api_eth_v2_beacon_block ({slot}, updated_date_time DateTime, block_root String,
    block_version String, block_total_bytes Nullable(UInt32), block_total_bytes_compressed Nullable(UInt32),
    parent_root String, state_root String, proposer_index UInt32, eth1_data_block_hash String,
    eth1_data_deposit_root String, {payload_columns}, meta_client_name String, meta_network_name String)
ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, slot_start_date_time, meta_client_name, block_root);
CREATE TABLE beacon_api_eth_v1_events_execution_payload (
    slot_start_date_time DateTime, block_root String, block_hash String, meta_network_name String)
ENGINE=MergeTree ORDER BY slot_start_date_time;
CREATE TABLE execution_engine_new_payload (event_date_time DateTime64(3), block_hash String, parent_hash String,
    block_number UInt64, gas_used UInt64, gas_limit UInt64, tx_count UInt32, blob_count UInt32, status String,
    meta_network_name String) ENGINE=MergeTree ORDER BY event_date_time;
""")


def head_block(number, version, payload, sentry="sentry", delay=2, size=900):
    """A block as one sentry records it. `payload` holds its payload columns from the hash on."""
    at = 1200 + number * 12
    print(f"INSERT INTO beacon_api_eth_v2_beacon_block VALUES ({number},{at},3,2352,{at + delay},'r{number}','{version}',"
          f"{size},500,'r{number - 1}','s',7,'e','d',{payload},'{sentry}','hoodi');")


def revealed(number, block_hash, parent_hash, gas, transactions, blobs):
    at = 1200 + number * 12
    print(f"INSERT INTO beacon_api_eth_v1_events_execution_payload VALUES ({at},'r{number}','{block_hash}','hoodi');")
    if gas is not None:
        # A client that rejects the payload doesn't get to describe it.
        print(f"INSERT INTO execution_engine_new_payload VALUES "
              f"(toDateTime({at + 1}),'{block_hash}','{parent_hash}',{number + 900},{gas},60000000,{transactions},{blobs},'VALID','hoodi'),"
              f"(toDateTime({at + 1}),'{block_hash}','{parent_hash}',{number + 900},1,1,1,1,'INVALID','hoodi');")


# Older sentries record 0 transactions and 0 bytes for a Gloas block, newer ones NULL.
old_sentry = "NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'','',0,0,0"
new_sentry = "NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'','',NULL,NULL,NULL"
head_block(100, "fulu", "'h100',1000,'fee',8,262144,5,60000000,30000000,'st','h99',210,4000,3000")
# Sentries can disagree on a block: early ones got its size wrong, and some recorded no transactions for a full block.
for number, sentries in {
    98: [("a", 2, 1800, "0,0,0"), ("b", 4, 900, "210,4000,3000")],
    99: [("a", 2, 1800, "210,4000,3000"), ("b", 4, 900, "0,0,0")],
}.items():
    for sentry, delay, size, transactions in sentries:
        head_block(number, "deneb", f"'h{number}',{number + 900},'fee',8,0,5,60000000,30000000,'st','h{number - 1}',{transactions}",
                   sentry, delay, size)
head_block(97, "deneb", "'h97',997,'fee',8,0,5,60000000,0,'st','h96',0,0,0")
head_block(101, "gloas", old_sentry)
revealed(101, "h101", "h100", 21000000, 150, 3)
head_block(102, "gloas", new_sentry)
revealed(102, "h102", "h101", 5000000, 40, 1)
model("fct_block_head", task=9000, bounds=(2364, 2424))
print("""
SELECT throwIf(countIf(slot IN (98, 99) AND block_total_bytes = 900 AND execution_payload_transactions_count = 210
        AND execution_payload_transactions_total_bytes = 4000) != 2,
    'A block should take the latest record of it, and its transactions from the latest that counted them')
FROM fct_block_head FINAL;
SELECT throwIf(countIf(slot = 97 AND execution_payload_transactions_count = 0) != 1,
    'A block that used no gas has 0 transactions')
FROM fct_block_head FINAL;
SELECT throwIf(countIf(slot >= 100) != 3
    OR countIf(slot = 100 AND execution_payload_block_hash = 'h100' AND execution_payload_block_number = 1000
        AND execution_payload_fee_recipient = 'fee' AND execution_payload_base_fee_per_gas = 8
        AND execution_payload_blob_gas_used = 262144 AND execution_payload_excess_blob_gas = 5
        AND execution_payload_gas_limit = 60000000 AND execution_payload_gas_used = 30000000
        AND execution_payload_parent_hash = 'h99' AND execution_payload_transactions_count = 210
        AND execution_payload_transactions_total_bytes = 4000) != 1,
    'The last Fulu block should keep the payload it carries')
FROM fct_block_head FINAL;
SELECT throwIf(countIf(slot = 101 AND execution_payload_block_hash = 'h101' AND execution_payload_block_number = 1001
        AND execution_payload_blob_gas_used = 393216 AND execution_payload_gas_limit = 60000000
        AND execution_payload_gas_used = 21000000 AND execution_payload_parent_hash = 'h100'
        AND execution_payload_transactions_count = 150 AND isNull(execution_payload_transactions_total_bytes)) != 1
    OR countIf(slot = 102 AND execution_payload_gas_used = 5000000) != 1,
    'A Gloas block should take its payload from what execution clients ran')
FROM fct_block_head FINAL;
""")
for number in (103, 104, 105, 106, 107):
    head_block(number, "gloas", old_sentry if number % 2 else new_sentry)
revealed(103, "h103", "h101", 7000000, 60, 0)
revealed(105, "h105", "h103", 8000000, 70, 2)
revealed(106, "h106", "h105", 0, 0, 0)
revealed(107, "h107", "h106", None, None, None)
model("fct_block_head", task=9100, bounds=(2436, 2484))
print("""
SELECT throwIf(countIf(slot = 102 AND isNull(execution_payload_block_number) AND isNull(execution_payload_gas_used)
        AND isNull(execution_payload_gas_limit) AND isNull(execution_payload_blob_gas_used)
        AND isNull(execution_payload_transactions_count) AND execution_payload_parent_hash = '') != 1,
    'A later run should empty a payload the chain did not build on')
FROM fct_block_head FINAL;
SELECT throwIf(countIf(slot = 102 AND execution_payload_block_hash = 'h102') != 1,
    'engine_newPayload timings find a block by the hash of its payload, kept by the chain or not')
FROM fct_block_head FINAL;
SELECT throwIf(countIf(slot IN (104, 107) AND isNull(execution_payload_block_number)
        AND isNull(execution_payload_gas_used) AND isNull(execution_payload_blob_gas_used)
        AND isNull(execution_payload_transactions_count) AND isNull(execution_payload_transactions_total_bytes)) != 2,
    'A payload withheld or never run should leave NULLs, not zeros')
FROM fct_block_head FINAL;
SELECT throwIf(countIf(slot IN (101, 103, 105) AND execution_payload_block_number = slot + 900) != 3
    OR countIf(slot = 106 AND execution_payload_block_number = 1006 AND execution_payload_gas_used = 0
        AND execution_payload_blob_gas_used = 0 AND execution_payload_transactions_count = 0) != 1,
    'A payload the chain built on, or the newest one, should be filled, and an empty one reads 0')
FROM fct_block_head FINAL;
SELECT throwIf(countIf(slot = 100 AND updated_date_time = fromUnixTimestamp(9000)) != 1,
    'A block that carries its payload has nothing to write again')
FROM fct_block_head FINAL;
""")

# The tables below fct_block_head, on the same slots. Slot 104 is canonical without a payload, and slot 102 is orphaned
# with a payload the chain dropped. Builder 9 won slots 101, 102 and 104.
for name in ("int_block_canonical", "fct_block", "int_block_mev_canonical", "fct_block_mev", "fct_block_mev_head"):
    print(f"DROP TABLE IF EXISTS {name};")
    target(name)
    alter(name, "payloadless_block_numbers")
print(f"""
DROP TABLE canonical_beacon_block;
DROP TABLE canonical_beacon_block_execution_payload_bid;
DROP TABLE beacon_api_eth_v1_events_execution_payload;
DROP TABLE beacon_api_eth_v2_beacon_block;
CREATE TABLE canonical_beacon_block ({slot}, block_root String, block_version String,
    block_total_bytes Nullable(UInt32), block_total_bytes_compressed Nullable(UInt32), parent_root String,
    state_root String, proposer_index UInt32, eth1_data_block_hash String, eth1_data_deposit_root String,
    {payload_columns}, meta_network_name String)
ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, slot_start_date_time);
""")
source("canonical_beacon_block_execution_payload_bid", """
    slot_start_date_time DateTime, block_root String, builder_index Nullable(UInt64), block_hash String,
    parent_block_hash String, fee_recipient String, gas_limit UInt64, value UInt64, execution_payment UInt64,
    meta_network_name String""")
source("beacon_api_eth_v1_events_execution_payload_bid", """
    slot_start_date_time DateTime, event_date_time DateTime64(3), block_hash String, parent_block_hash String,
    fee_recipient String, gas_limit UInt64, value UInt64, execution_payment UInt64, meta_network_name String""")
source("beacon_api_eth_v1_events_execution_payload", """
    slot_start_date_time DateTime, block_root String, block_hash String, builder_index Nullable(UInt64),
    meta_network_name String""")
source("beacon_api_eth_v2_beacon_block", """
    slot_start_date_time DateTime, block_root String, bid_value Nullable(UInt64), execution_payment Nullable(UInt64),
    meta_network_name String""")
source("canonical_beacon_state_builder", """
    epoch UInt32, epoch_start_date_time DateTime, builder_index UInt64, pubkey String, meta_network_name String""")
source("mev_relay_proposer_payload_delivered", """
    slot_start_date_time DateTime, block_hash String, builder_pubkey String, proposer_pubkey String,
    proposer_fee_recipient String, gas_limit UInt64, gas_used UInt64, value UInt256, num_tx UInt32, relay_name String,
    meta_network_name String""")
source("mev_relay_bid_trace", """
    slot_start_date_time DateTime, block_hash String, timestamp_ms Int64, meta_network_name String""")
no_payload = "NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'','',NULL,NULL,NULL"
for number, payload in {
    100: "'h100',1000,'fee',8,262144,5,60000000,30000000,'st','h99',210,4000,3000",
    101: "'h101',1001,'fee',8,393216,5,60000000,21000000,'st','h100',150,3000,2000",
    103: "'h103',1003,'fee',8,0,5,60000000,0,'st','h101',0,0,0",
    104: no_payload,
}.items():
    print(f"INSERT INTO canonical_beacon_block VALUES ({number},{1200 + number * 12},3,2352,'r{number}',"
          f"'{'fulu' if number == 100 else 'gloas'}',900,500,'p','s',7,'e','d',{payload},'hoodi');")
for number, parent in {101: "h100", 102: "h101", 104: "h103"}.items():
    at = 1200 + number * 12
    if number != 102:
        print(f"INSERT INTO canonical_beacon_block_execution_payload_bid VALUES "
              f"({at},'r{number}',9,'h{number}','{parent}','fee',60000000,5,0,'hoodi');")
    if number != 104:
        print(f"INSERT INTO beacon_api_eth_v1_events_execution_payload VALUES ({at},'r{number}','h{number}',9,'hoodi');")
for name in ("int_block_canonical", "fct_block", "int_block_mev_canonical", "fct_block_mev_head", "fct_block_mev"):
    model(name, task=9200, bounds=(2400, 2448))
print("""
SELECT throwIf(count() != 5
    OR countIf(slot = 101 AND status = 'canonical' AND execution_payload_block_number = 1001) != 1
    OR countIf(slot = 103 AND execution_payload_block_number = 1003 AND execution_payload_gas_used = 0) != 1
    OR countIf(slot = 104 AND status = 'canonical' AND isNull(execution_payload_block_number)) != 1
    OR countIf(slot = 102 AND status = 'orphaned' AND isNull(execution_payload_block_number)) != 1,
    'A block without a payload should have no block number, canonical or orphaned')
FROM fct_block FINAL;
SELECT throwIf(count() != 3
    OR countIf(slot = 101 AND status = 'canonical' AND block_number = 1001 AND gas_used = 21000000
        AND transaction_count = 150) != 1
    OR countIf(slot = 104 AND status = 'canonical' AND isNull(block_number) AND isNull(gas_used)
        AND isNull(transaction_count)) != 1
    OR countIf(slot = 102 AND status = 'orphaned' AND isNull(block_number) AND isNull(gas_used)
        AND isNull(transaction_count)) != 1,
    'A builder block without a payload should have no block number, gas or transactions, not zeros')
FROM fct_block_mev FINAL;
""")
