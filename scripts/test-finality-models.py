"""Render isolated fixtures for the finalized checkpoint models' real incremental inserts.

Run from the repository root with
python3 scripts/test-finality-models.py | clickhouse local --multiquery
"""

import re
from pathlib import Path


def render(name, start, end, task=7300):
    header, sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[1:]
    declared = set(re.findall(r'"\{\{\w+\}\}\.(\w+)"', header))
    missing = set(re.findall(r'{{ index .dep "{{\w+}}" "(\w+)"', sql)) - declared
    if missing:
        raise ValueError(f"{name} reads undeclared inputs {sorted(missing)}")
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', sql)
    sql = sql.replace('`{{ .self.database }}`.`{{ .self.table }}`', name)
    sql = sql.replace('{{ .env.NETWORK }}', 'hoodi').replace('{{ .task.start }}', str(task))
    sql = sql.replace('{{ .bounds.start }}', str(start)).replace('{{ .bounds.end }}', str(end))
    print(sql.rstrip() + ';')


def target(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER"
    migration = next(text for text in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in text)
    ddl = migration.split(f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' (")[1]
    columns = ddl.split(') ENGINE')[0]
    key = ddl.split('ORDER BY ')[1].splitlines()[0]
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};")


def root(char):
    return "0x" + char * 64


# The window follows head events, so it keeps moving while finality stalls, and it must
# trail them by more than the 767s an epoch takes to finalize plus late sentry uploads.
header = Path("models/transformations/int_finalized_checkpoint_by_node.sql").read_text().split("---\n", 2)[1]
if '    - "{{external}}.beacon_api_eth_v1_events_head"' not in header:
    raise ValueError("int_finalized_checkpoint_by_node must follow head events through finality stalls")
if int(re.search(r"^\s*buffer: (\d+)", header, re.M)[1]) < 6 * 32 * 12:
    raise ValueError("int_finalized_checkpoint_by_node must stay six epochs behind the head")

print("""
CREATE TABLE beacon_api_eth_v1_events_finalized_checkpoint (
    epoch UInt32, epoch_start_date_time DateTime, block FixedString(66), state FixedString(66),
    event_date_time DateTime64(3), execution_optimistic Bool, meta_client_name String, meta_network_name String,
    meta_consensus_implementation String, meta_consensus_version String,
    meta_consensus_version_major String, meta_consensus_version_minor String
) ENGINE = MergeTree ORDER BY (epoch_start_date_time, meta_client_name);
""")
for name in ("int_finalized_checkpoint_by_node", "fct_finalized_checkpoint_agreement"):
    target(name)

A, B, C, H, S = (root(c) for c in "abcef")


def event(epoch, client, impl, version, block, state, at, network="hoodi", optimistic=0):
    major, minor = (re.findall(r"\d+", version) + ["", ""])[:2]
    start = epoch * 384
    return (f"({epoch},{start},'{block}','{state}',toDateTime64({start + at},3),{optimistic},'{client}',"
            f"'{network}','{impl}','{version}','{major}','{minor}')")


def insert(*rows):
    print("INSERT INTO beacon_api_eth_v1_events_finalized_checkpoint VALUES\n    " + ",\n    ".join(rows) + ";")


def run(task):
    render("int_finalized_checkpoint_by_node", 3840, 5800, task)
    render("fct_finalized_checkpoint_agreement", 3840, 4608, task)


insert(
    # Epoch 10 starts on the window's first position. Every beacon node finalized A once
    # Grandine's fields are read correctly, including a Grandine release with the fields in order.
    event(10, "lh", "lighthouse", "v8.0.0", A, S, 770),
    event(10, "lh", "lighthouse", "v8.0.0", A, S, 900),
    event(10, "gr", "grandine", "3.0.0", H, A, 771),
    event(10, "gr-fixed", "grandine", "3.1.0", A, S, 771),
    event(10, "gr-fixed-patch", "grandine", "3.0.9", A, S, 771),
    event(10, "ls", "lodestar", "v1.47.0", A, S, 772),
    event(10, "nb", "nimbus", "v25.11.0", A, S, 775, optimistic=1),
    event(10, "nb", "nimbus", "v25.11.0", A, S, 800),
    event(10, "other", "teku", "25.12.0", C, S, 776, network="sepolia"),
    # Epoch 11: B is a minority checkpoint. Grandine holds it, and teku reported both roots.
    event(11, "lh", "lighthouse", "v8.0.0", A, S, 770),
    event(11, "nb", "nimbus", "v25.11.0", A, S, 771),
    event(11, "cp", "caplin", "v3.3.0", A, S, 772),
    event(11, "tk", "teku", "25.12.0", A, S, 773),
    event(11, "tk", "teku", "25.12.0", B, S, 790),
    event(11, "gr", "grandine", "3.0.0", H, B, 774),
    event(11, "pr", "prysm", "v7.1.0", B, S, 775),
    # Another client reports Grandine's head root as finalized. Grandine's state still holds its checkpoint.
    event(11, "gr-head", "grandine", "3.0.0", B, A, 776),
    # Epoch 12 starts on the window's last position, split one against one.
    event(12, "lh", "lighthouse", "v8.0.0", A, S, 770),
    event(12, "pr", "prysm", "v7.1.0", C, S, 771),
    # Epoch 13 starts after the summary's window and must wait for the next one.
    event(13, "lh", "lighthouse", "v8.0.0", A, S, 770),
    event(13, "pr", "prysm", "v7.1.0", C, S, 771),
    # Epochs 14 and 15 have no other client to compare with yet, so the version decides,
    # which is wrong for a 3.0 patch that fixes the field order.
    event(14, "gr-fixed", "grandine", "3.1.0", A, S, 771),
    event(14, "gr-fixed-patch", "grandine", "3.0.9", A, S, 772),
    event(15, "gr", "grandine", "3.0.0", H, A, 770),
)
run(7300)

print(f"""
SELECT throwIf(count() != 20
    OR countIf(epoch = 10 AND block_root != '{A}') != 0
    OR countIf(epoch = 11 AND meta_client_name = 'gr' AND block_root = '{B}') != 1
    OR countIf(epoch = 11 AND meta_client_name = 'gr-head' AND block_root = '{A}') != 1
    OR countIf(epoch IN (14, 15) AND block_root = '{A}') != 2
    OR countIf(epoch = 11 AND meta_client_name = 'tk' AND block_root = '{A}' AND reported_block_root_count = 2) != 1
    OR countIf(epoch = 14 AND meta_client_name = 'gr-fixed-patch' AND block_root = '{S}') != 1
    OR countIf(reported_block_root_count != 1) != 1
    OR countIf(meta_client_name = 'lh' AND epoch = 10 AND first_event_date_time = toDateTime64(4610, 3)) != 1
    OR countIf(meta_client_name = 'nb' AND epoch = 10 AND execution_optimistic) != 1,
    'Client fields were not normalized per beacon node')
FROM int_finalized_checkpoint_by_node FINAL;

SELECT throwIf(count() != 3
    OR countIf(epoch = 10 AND block_root = '{A}' AND node_count = 6 AND block_root_node_count = 6 AND block_root_count = 1
               AND node_count_by_implementation = map('grandine', 3, 'lighthouse', 1, 'lodestar', 1, 'nimbus', 1)
               AND first_event_date_time = toDateTime64(4610, 3)) != 1
    OR countIf(epoch = 11 AND block_root = '{A}' AND node_count = 7 AND block_root_node_count = 5 AND block_root_count = 2
               AND node_count_by_implementation['teku'] = 1) != 1
    OR countIf(epoch = 12 AND block_root = '{C}' AND node_count = 2 AND block_root_node_count = 1 AND block_root_count = 2) != 1,
    'Wrong per-epoch agreement summary')
FROM fct_finalized_checkpoint_agreement FINAL;
""")

# Two late Grandine reports in epoch 11 still leave A the majority. Late reports in epochs
# 14 and 15 give the Grandine nodes a reference, and a rerun replaces each node's row.
insert(
    event(11, "gr2", "grandine", "3.0.0", H, B, 1500),
    event(11, "gr3", "grandine", "3.0.0", H, B, 1501),
    event(14, "lh", "lighthouse", "v8.0.0", A, S, 1500),
    event(15, "lh", "lighthouse", "v8.0.0", A, S, 1500),
)
run(7400)

print(f"""
SELECT throwIf(count() != 3
    OR countIf(epoch = 11 AND block_root = '{A}' AND node_count = 9 AND block_root_node_count = 5 AND block_root_count = 2
               AND node_count_by_implementation['grandine'] = 4) != 1,
    'A rerun must replace the epoch summary')
FROM fct_finalized_checkpoint_agreement FINAL;

SELECT throwIf(count() != 5 OR countIf(block_root = '{A}') != 5,
    'A rerun must leave one row per node with its root read against the new reports')
FROM int_finalized_checkpoint_by_node FINAL WHERE epoch IN (14, 15);
""")
