"""Check who the validator queue and exit tables count, and for whom.

The tables are Distributed and read over the network, as in production, so this needs a server. Run
from the repository root with
python3 scripts/test-validator-queue-and-exits.py | clickhouse client --multiquery
"""

import re
from pathlib import Path

QUEUE = "fct_validator_queue_by_withdrawal_address_daily"
EXITS = "fct_validator_exit_by_entity_daily"
EPOCH = 1000
DAY = 1_797_811_200
NOON = DAY + 43_200
ETH = 10**9


def table(name, columns, engine):
    print(f"CREATE TABLE {name}_local ({columns}) ENGINE = {engine};")
    print(f"CREATE TABLE {name} AS {name}_local ENGINE = Distributed('default', currentDatabase(), {name}_local);")


def target(name):
    migration = next(
        text for text in (p.read_text() for p in sorted(Path("migrations").glob("*.up.sql"), reverse=True))
        if f"CREATE TABLE {name}_local ON CLUSTER" in text
    )
    ddl = migration.split(f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' (")[1]
    columns, engine = ddl.split(") ENGINE", 1)
    version = re.search(r"'{replica}',\s*`(\w+)`", engine)[1]
    key = engine.split("ORDER BY ")[1].splitlines()[0]
    table(name, columns, f"ReplacingMergeTree({version}) ORDER BY {key}")


def render(model, task, start=0, end=0):
    sql = Path(f"models/transformations/{model}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", model)
    sql = re.sub(r"{{ if eq \.env\.NETWORK .*?}}(.*?){{ end }}", r"\1", sql, flags=re.S)
    values = {".task.start": task, ".bounds.start": start, ".bounds.end": end, ".env.NETWORK": "mainnet"}
    for name, value in values.items():
        sql = sql.replace("{{ %s }}" % name, str(value))
    if "{{" in sql:
        raise ValueError(f"{model} has a template this check cannot render: {re.findall(r'{{.*?}}', sql)}")
    for statement in sql.split(";"):
        if re.sub(r"--[^\n]*", "", statement).strip():
            print(statement.strip() + ";")


def insert(table, columns, rows):
    print(f"INSERT INTO {table} ({columns}) VALUES " + ", ".join(repr(r).replace("None", "NULL") for r in rows) + ";")


def expect(query, value, message):
    print(f"SELECT throwIf(NOT (({query}) = {value}), '{message}');")


def address(n):
    return "0x" + f"{n:040x}"


def credentials(n, prefix="02"):
    return f"0x{prefix}" + "0" * 22 + f"{n:040x}"


print("SET distributed_foreground_insert = 1, prefer_localhost_replica = 0;")
for name in (QUEUE, EXITS):
    target(name)
table(
    "dim_validator",
    "epoch UInt32, epoch_start_date_time DateTime, validator_index UInt32, pubkey String, "
    "withdrawal_address Nullable(String), status LowCardinality(String), slashed Bool, "
    "effective_balance Nullable(UInt64)",
    "ReplacingMergeTree(epoch) ORDER BY validator_index",
)
table(
    "dim_validator_attribution",
    "updated_date_time DateTime DEFAULT 1, validator_index UInt32, from_epoch UInt32, "
    "to_epoch Nullable(UInt32), organisation LowCardinality(String), "
    "allocator LowCardinality(String), operator String, operator_organisation LowCardinality(String), "
    "principal LowCardinality(String), custodian LowCardinality(String)",
    "ReplacingMergeTree(updated_date_time) ORDER BY (validator_index, from_epoch)",
)
table(
    "canonical_beacon_state_pending_consolidation",
    "meta_network_name String, epoch_start_date_time DateTime, position_in_queue UInt32, "
    "source_index UInt32, target_index UInt32",
    "ReplacingMergeTree ORDER BY (epoch_start_date_time, position_in_queue)",
)
table(
    "canonical_beacon_state_pending_deposit",
    "meta_network_name String, epoch_start_date_time DateTime, position_in_queue UInt32, "
    "pubkey String, withdrawal_credentials FixedString(66), amount UInt128",
    "ReplacingMergeTree ORDER BY (epoch_start_date_time, position_in_queue)",
)
table(
    "canonical_beacon_validators",
    "meta_network_name String, epoch_start_date_time DateTime, `index` UInt32, "
    "effective_balance Nullable(UInt64)",
    "ReplacingMergeTree ORDER BY (epoch_start_date_time, `index`)",
)
table(
    "fct_validator_event",
    "slot UInt32, slot_start_date_time DateTime, epoch UInt32, epoch_start_date_time DateTime, "
    "validator_index UInt32, event_type LowCardinality(String)",
    "ReplacingMergeTree ORDER BY (validator_index, slot_start_date_time, event_type)",
)

# index: (address, status, ETH, organisation)
validators = {
    1: (1, "active_exiting", 32, "a"),
    2: (1, "active_exiting", 1024, "a"),
    3: (1, "active_exiting", 33, "a"),
    4: (1, "exited_unslashed", 32, "a"),
    5: (2, "active_ongoing", 2048, "b"),
    6: (3, "active_ongoing", 64, "c"),
    7: (3, "active_ongoing", 32, "d"),
    8: (3, "active_ongoing", 33, "d"),
    9: (None, "active_exiting", 32, ""),
    10: (1, "active_slashed", 32, "a"),
    11: (1, "active_ongoing", 32, "a"),
    12: (1, "exited_unslashed", 32, "a"),
    13: (4, "active_slashed", 32, "e"),
}
insert(
    "dim_validator",
    "epoch, epoch_start_date_time, validator_index, pubkey, withdrawal_address, status, slashed, effective_balance",
    [(EPOCH, NOON, i, f"0xkey{i}", a and address(a), s, s.endswith("_slashed"), e * ETH) for i, (a, s, e, _) in validators.items()],
)
insert(
    "dim_validator_attribution",
    "validator_index, from_epoch, to_epoch, organisation, operator_organisation",
    [(1, 0, 900, "before", "x"), (1, 900, None, "a", "x")]
    + [(i, 0, None, o, "x") for i, (_, _, _, o) in validators.items() if o and i != 1],
)
insert(
    "canonical_beacon_state_pending_consolidation",
    "meta_network_name, epoch_start_date_time, position_in_queue, source_index, target_index",
    [("mainnet", NOON, 0, 4, 5), ("mainnet", NOON, 1, 3, 5), ("mainnet", NOON, 2, 13, 5), ("mainnet", NOON - 384, 0, 11, 5), ("hoodi", NOON, 9, 11, 5)],
)
insert(
    "canonical_beacon_state_pending_deposit",
    "meta_network_name, epoch_start_date_time, position_in_queue, pubkey, withdrawal_credentials, amount",
    [
        ("mainnet", NOON, 0, "0xkey5", credentials(9), 7 * ETH),
        ("mainnet", NOON, 1, "0xnew1", credentials(3), 32 * ETH),
        ("mainnet", NOON, 2, "0xnew2", credentials(8), 100 * ETH),
        ("mainnet", NOON, 3, "0xnew3", credentials(0, "00"), 32 * ETH),
    ],
)
newer_epoch = "INSERT INTO canonical_beacon_validators VALUES ('mainnet', %d, 0, 0);"
render(QUEUE, 1500)
expect(f"SELECT count() FROM {QUEUE}", 0, "Nothing must be written while the snapshot is the newest epoch")
print(newer_epoch % (NOON + 384))
render(QUEUE, 2000)

rows = f"SELECT %s FROM {QUEUE} FINAL WHERE withdrawal_address = '%s' AND organisation = '%s'"
expect(rows % ("(exit_count, exit_effective_balance, exit_large_effective_balances)", address(1), "a"),
       f"(2, {1056 * ETH}, [{1024 * ETH}])", "Consolidation sources, exited and slashed validators must not count as exits")
expect(rows % ("(consolidation_source_count, active_consolidation_source_count, consolidation_source_effective_balance, active_consolidation_source_effective_balance)", address(1), "a"),
       f"(2, 1, {65 * ETH}, {33 * ETH})", "A source must stay counted after it exits, and only this network and epoch")
expect(rows % ("(consolidation_target_count, consolidation_target_effective_balance, deposit_amount)", address(2), "b"),
       f"(3, {65 * ETH}, {7 * ETH})", "A target gets its unslashed sources stake, and a top-up goes to its own validator")
expect(rows % ("(consolidation_source_count, active_consolidation_source_count)", address(4), "e"), "(1, 0)",
       "A slashed source must not count as active")
expect(f"SELECT (organisation, operator_organisation, deposit_amount) FROM {QUEUE} FINAL WHERE withdrawal_address = '{address(3)}'",
       f"('unknown', 'x', {32 * ETH})", "A new validator must only take the roles its whole address shares")
expect(rows % ("deposit_amount", address(8), "unknown"), 100 * ETH, "A deposit from a new address must be unknown")
expect(rows % ("(exit_count, deposit_amount)", "", "unknown"), f"(1, {32 * ETH})", "0x00 stake must have no address")
expect(f"SELECT (sum(exit_count + active_consolidation_source_count), count()) FROM {QUEUE} FINAL",
       "(4, 6)", "The rows must add up to the exiting validators")

insert(
    "dim_validator",
    "epoch, epoch_start_date_time, validator_index, pubkey, withdrawal_address, status, slashed, effective_balance",
    [(EPOCH + 1, NOON + 384, i, f"0xkey{i}", a and address(a), "active_ongoing", False, e * ETH) for i, (a, _, e, _) in validators.items()],
)
print(newer_epoch % (NOON + 768))
render(QUEUE, 3000)
expect(f"SELECT (count(), sum(exit_count), sum(consolidation_target_count), sum(deposit_amount), min(epoch)) FROM {QUEUE} FINAL",
       f"(6, 0, 0, 0, {EPOCH + 1})", "Groups that left the queues must keep rows of zeros")

at = lambda i, kind, second=0, epoch=EPOCH: (second // 12, DAY + second, epoch, DAY + second // 384 * 384, i, kind)
insert(
    "fct_validator_event", "slot, slot_start_date_time, epoch, epoch_start_date_time, validator_index, event_type",
    [at(1, "voluntary_exit", 0, 800), at(2, "voluntary_exit", 12), at(2, "exit_request", 12), at(6, "exit_request", 86_388),
     at(7, "voluntary_exit", 86_400), at(3, "consolidation_source"), at(10, "slashed"), at(9, "voluntary_exit", 24)],
)
insert(
    "canonical_beacon_validators", "meta_network_name, epoch_start_date_time, `index`, effective_balance",
    [("mainnet", DAY, 1, 32 * ETH), ("mainnet", DAY, 2, 1024 * ETH), ("mainnet", DAY + 384, 2, 0), ("mainnet", DAY, 9, 32 * ETH),
     ("mainnet", DAY + 86_016, 6, 64 * ETH), ("mainnet", DAY + 86_400, 7, 32 * ETH)],
)
render(EXITS, 2000, DAY + 3600, DAY + 7200)
rows = f"SELECT %s FROM {EXITS} FINAL WHERE organisation = '%s'"
counts = "(voluntary_exit_count, voluntary_exit_effective_balance, exit_request_count, exit_request_effective_balance)"
expect(rows % (counts, "before"), f"(1, {32 * ETH}, 0, 0)", "Attribution must be as of the epoch of the exit")
expect(rows % (counts, "a"), f"(1, {1024 * ETH}, 0, 0)", "A signed exit must win over a request in the same block")
expect(rows % (counts, "c"), f"(0, 0, 1, {64 * ETH})", "The whole day must be counted, also outside the bounds")
expect(rows % (counts, "unknown"), f"(1, {32 * ETH}, 0, 0)", "Validators without attribution must be unknown")
expect(f"SELECT (count(), uniqExact(day_start_date)) FROM {EXITS} FINAL", "(4, 1)", "Only days the bounds touch are written")

print("ALTER TABLE fct_validator_event_local DELETE WHERE validator_index = 6 SETTINGS mutations_sync = 1;")
render(EXITS, 3000, DAY + 3600, DAY + 7200)
expect(rows % (counts, "c"), "(0, 0, 0, 0)", "An entity a recount drops must keep a row of zeros")
