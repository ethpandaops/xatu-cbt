"""Check which stake counts as left to consolidate, asked for and newly activated, and on which day.

The tables are Distributed and read over the network, as in production, so this needs a server. Run
from the repository root with
python3 scripts/test-validator-consolidation-uptake.py | clickhouse client --multiquery
"""

import re
from pathlib import Path

UPTAKE = "fct_validator_consolidation_uptake_by_entity_daily"
MOVEMENT = "fct_validator_stake_movement_daily"
GENESIS = 1_606_824_023
DAY = 86_400
START = 1_795_564_800  # 25 November 2026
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


def render(model, task, start, end):
    sql = Path(f"models/transformations/{model}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", model)
    sql = re.sub(r"{{ if eq \.env\.NETWORK .*?}}(.*?){{ end }}", r"\1", sql, flags=re.S)
    values = {".task.start": task, ".bounds.start": start, ".bounds.end": end, ".env.GENESIS_TIMESTAMP": GENESIS}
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


def snapshot(day):
    """Slot the snapshot of a day, counted from the first, is taken at: the start of its last epoch"""
    return (START + (day + 1) * DAY - 1 - GENESIS) // 384 * 32


def event(index, kind, slot):
    return (slot, GENESIS + slot * 12, index, kind)


def date(day):
    return f"toDate({START} + {day} * {DAY})"


print("SET distributed_foreground_insert = 1, prefer_localhost_replica = 0;")
for name in (UPTAKE, MOVEMENT):
    target(name)
table(
    "dim_validator",
    "validator_index UInt32, withdrawal_address Nullable(String), credential_type LowCardinality(String), "
    "activation_epoch Nullable(UInt32)",
    "ReplacingMergeTree ORDER BY validator_index",
)
table(
    "dim_validator_attribution",
    "validator_index UInt32, from_epoch UInt32, to_epoch Nullable(UInt32), organisation LowCardinality(String), "
    "allocator LowCardinality(String), operator_organisation LowCardinality(String), operator String, "
    "principal LowCardinality(String), custodian LowCardinality(String)",
    "ReplacingMergeTree ORDER BY (validator_index, from_epoch)",
)
table(
    "fct_validator_event",
    "slot UInt32, slot_start_date_time DateTime, validator_index UInt32, event_type LowCardinality(String)",
    "ReplacingMergeTree ORDER BY (validator_index, slot_start_date_time, event_type)",
)
table(
    "fct_validator_balance_daily",
    "updated_date_time DateTime, day_start_date Date, validator_index UInt32, effective_balance Nullable(UInt64), "
    "status LowCardinality(String)",
    "ReplacingMergeTree(updated_date_time) ORDER BY (validator_index, day_start_date)",
)
table(
    "fct_validator_operation_daily",
    "updated_date_time DateTime, day_start_date Date, operation LowCardinality(String), amount Nullable(UInt64)",
    "ReplacingMergeTree(updated_date_time) ORDER BY (day_start_date, operation)",
)
table(
    "fct_validator_exit_by_entity_daily",
    "updated_date_time DateTime, day_start_date Date, organisation String, voluntary_exit_effective_balance UInt64, "
    "exit_request_effective_balance UInt64",
    "ReplacingMergeTree(updated_date_time) ORDER BY (day_start_date, organisation)",
)

# index: (address, ETH, organisation, operator)
validators = {
    # An address with three small validators and a large one
    1: ("0xa", 32, "a", "x"), 2: ("0xa", 33, "a", "x"), 3: ("0xa", 32, "a", "x"), 4: ("0xa", 2048, "a", "x"),
    # Alone at its address, or in its attribution there
    5: ("0xb", 32, "a", "x"), 6: ("0xc", 32, "b", "x"), 7: ("0xc", 32, "b", "y"),
    # Mostly consolidated: two that average 64 ETH
    8: ("0xd", 32, "c", "x"), 9: ("0xd", 96, "c", "x"),
    # No attribution, and 0x00 credentials until the third day
    10: ("0xe", 32, "", ""), 11: ("0xe", 32, "", ""), 12: ("0xe", 32, "", ""),
    # Left 0x00 credentials behind only later than all of this
    13: ("0xe", 32, "", ""),
    # A source that holds 2,048 ETH
    14: ("0xa", 2048, "a", "x"),
}
insert("dim_validator", "validator_index, withdrawal_address, credential_type, activation_epoch",
       [(i, a, "0x00" if i == 13 else "0x01", 1000) for i, (a, _, _, _) in validators.items()])
insert("dim_validator_attribution", "validator_index, from_epoch, to_epoch, organisation, operator_organisation, operator",
       [(1, 0, 900, "before", "z", "z"), (1, 900, None, "a", "o", "x")]
       + [(i, 0, None, o, o and "o", x) for i, (_, _, o, x) in validators.items() if i != 1])
asked = {
    2: snapshot(0),  # the last slot of the first day's snapshot
    3: snapshot(0) + 1,  # the first after it
    1: snapshot(28),  # the last of the 28 days, and
    11: snapshot(28) + 1,  # just past them
    14: snapshot(1),
}
insert("fct_validator_event", "slot, slot_start_date_time, validator_index, event_type",
       [event(i, "consolidation_source", slot) for i, slot in asked.items()]
       + [event(12, "bls_to_execution_change", snapshot(1) + 1), event(5, "voluntary_exit", snapshot(0) - 9)])


def status(i, day):
    if i in asked and asked[i] <= snapshot(day):
        return "active_exiting" if day < 3 or i in (1, 11) else "exited_unslashed" if day < 6 else "withdrawal_done"
    return "active_exiting" if i == 5 else "active_ongoing"


insert("fct_validator_balance_daily", "updated_date_time, day_start_date, validator_index, effective_balance, status",
       [(1, START // DAY + day, i, 0 if status(i, day) == "withdrawal_done" else eth * ETH, status(i, day))
        for day in range(-1, 31) for i, (_, eth, _, _) in validators.items()]
       + [(0, START // DAY, 1, 9999 * ETH, "active_ongoing")])

render(UPTAKE, 1000, START + 3600, START + 2 * DAY)
rows = (f"SELECT (consolidatable_effective_balance / {ETH}, queued_effective_balance / {ETH}, requested_effective_balance_next_28d / {ETH}) "
        f"FROM {UPTAKE} FINAL WHERE day_start_date = {date('%d')} AND organisation = '%s' AND operator_organisation = '%s'")
expect(rows % (0, "a", "o"), "(64, 33, 64)", "A request at the snapshot must be queued, and later ones asked for up to 28 days on")
expect(rows % (1, "a", "o"), "(32, 65, 32)", "One small validator beside a large one must still count once the others left")
expect(rows % (0, "b", "o"), "(0, 0, 0)", "Validators under different attributions must not count together")
expect(rows % (0, "c", "o"), "(0, 0, 0)", "A group that averages 64 ETH must have none left")
expect(rows % (0, "unknown", "unknown"), "(64, 0, 0)", "Validators must count once their 0x00 credentials are gone, and requests past 28 days not at all")
expect(rows % (2, "unknown", "unknown"), "(96, 0, 32)", "A credential change must count from its own day on")
expect(f"SELECT uniqExact(day_start_date) FROM {UPTAKE}", 3, "Only days the bounds touch are written")

insert("dim_validator_attribution", "validator_index, from_epoch, to_epoch, organisation, operator_organisation, operator",
       [(i, 0, 1, "c", "o", "x") for i in (8, 9)] + [(i, 1, None, "d", "o", "x") for i in (8, 9)])
print("OPTIMIZE TABLE dim_validator_attribution_local FINAL;")
render(UPTAKE, 2000, START, START + 1)
expect(f"SELECT count() FROM {UPTAKE} FINAL WHERE day_start_date = {date(0)} AND organisation = 'c'", 1,
       "An entity a recount drops must keep a row of zeros")
expect(f"SELECT max(updated_date_time) FROM {UPTAKE} FINAL WHERE day_start_date = {date(1)}", "toDateTime(1000)",
       "Other days must be left alone")

epoch = lambda day, second=0: -(-(START + day * DAY + second - GENESIS) // 384)
new = {
    20: (epoch(0), {0: 32, 1: 2048}),  # activated on the first day, topped up on the next
    21: (epoch(0, DAY - 1) - 1, {0: 32}),
    22: (epoch(1), {1: 1024}),  # the first epoch of the second day
    23: (epoch(0) - 1, {0: 32}),  # the last of the day before
}
insert("dim_validator", "validator_index, withdrawal_address, credential_type, activation_epoch",
       [(i, "0xf", "0x02", e) for i, (e, _) in new.items()])
insert("fct_validator_balance_daily", "updated_date_time, day_start_date, validator_index, effective_balance, status",
       [(1, START // DAY + day, i, max((d, e) for d, e in held.items() if d <= day)[1] * ETH, "active_ongoing")
        for i, (_, held) in new.items() for day in range(16) if day >= min(held)])
insert("fct_validator_operation_daily", "updated_date_time, day_start_date, operation, amount",
       [(1, START // DAY, "deposit", 32 * ETH), (0, START // DAY, "deposit", 5 * ETH), (1, START // DAY, "top_up", 3 * ETH),
        (1, START // DAY, "withdrawal_full", 64 * ETH), (1, START // DAY, "exit_request", None), (1, START // DAY + 1, "deposit", 7 * ETH)])
insert("fct_validator_exit_by_entity_daily", "updated_date_time, day_start_date, organisation, voluntary_exit_effective_balance, exit_request_effective_balance",
       [(1, START // DAY + 1, "a", 32 * ETH, 1 * ETH), (0, START // DAY + 1, "a", 9 * ETH, 0), (1, START // DAY + 1, "b", 0, 64 * ETH), (1, START // DAY + 2, "a", 0, 0)])
render(MOVEMENT, 1000, START + 3600, START + 15 * DAY + 60)
rows = f"SELECT %s FROM {MOVEMENT} FINAL WHERE day_start_date = {date('%d')}"
arrays = ("(arraySlice(arrayMap(x -> x / 1000000000, activated_effective_balances), 1, 3), "
          "arraySlice(arrayMap(x -> x / 1000000000, activated_large_effective_balances), 1, 3))")
expect(rows % (arrays, 0), "([64, 32, 0], [0, 0, 0])", "Validators must count on the day their activation epoch starts")
expect(rows % (arrays, 1), "([1024, 2080, 32], [1024, 2048, 0])", "Stake must be what it is on the day, by days since activation")
expect(rows % ("(activated_effective_balances[15], length(activated_effective_balances))", 14), f"({2080 * ETH}, 15)",
       "Validators must count until 14 days after they activated")
expect(rows % ("arraySum(activated_effective_balances)", 15), 1024 * ETH, "And no longer")
expect(rows % (f"requested_consolidation_effective_balance / {ETH}", 0), 33, "A request at the snapshot must count that day")
expect(rows % (f"requested_consolidation_effective_balance / {ETH}", 1), 32, "One after it the next, and large sources never")
expect(rows % (f"(active_validator_count, active_effective_balance / {ETH})", 3),
       f"({len(validators) - 3 + len(new)}, {sum(e for i, (_, e, _, _) in validators.items() if i not in (2, 3, 14)) + 2048 + 32 + 1024 + 32})",
       "Validators that left must not count as active")
expect(f"SELECT groupArray((deposit_amount / {ETH}, exit_effective_balance / {ETH})) FROM (SELECT * FROM {MOVEMENT} FINAL ORDER BY day_start_date LIMIT 3)",
       "[(35, NULL), (7, 97), (0, 0)]", "Deposits and exits must be the totals of their tables, and unknown exits NULL")
