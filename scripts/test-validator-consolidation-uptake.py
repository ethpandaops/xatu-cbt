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


def statements(model, task, start, end):
    sql = Path(f"models/transformations/{model}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", model).replace("`{{ .self.database }}`.", "")
    sql = re.sub(r"{{ if eq \.env\.NETWORK .*?}}(.*?){{ end }}", r"\1", sql, flags=re.S)
    values = {".task.start": task, ".bounds.start": start, ".bounds.end": end, ".env.GENESIS_TIMESTAMP": GENESIS, ".env.NETWORK": "mainnet"}
    for name, value in values.items():
        sql = sql.replace("{{ %s }}" % name, str(value))
    if "{{" in sql:
        raise ValueError(f"{model} has a template this check cannot render: {re.findall(r'{{.*?}}', sql)}")
    return [s.strip() + ";" for s in sql.split(";") if re.sub(r"--[^\n]*", "", s).strip()]


def render(model, task, start, end):
    print("\n".join(statements(model, task, start, end)))


def insert(table, columns, rows):
    print(f"INSERT INTO {table} ({columns}) VALUES " + ", ".join(repr(r).replace("None", "NULL") for r in rows) + ";")


def expect(query, value, message):
    print(f"SELECT throwIf(NOT (({query}) = {value}), '{message}');")


def snapshot(day):
    """Slot the snapshot of a day, counted from the first, is taken at: the start of its last epoch"""
    return (START + (day + 1) * DAY - 1 - GENESIS) // 384 * 32


def event(index, kind, slot):
    return (slot, GENESIS + slot * 12, GENESIS + slot // 32 * 384, index, kind)


def date(day):
    return f"toDate({START} + {day} * {DAY})"


print("SET distributed_foreground_insert = 1, prefer_localhost_replica = 0;")
for name in (UPTAKE, MOVEMENT):
    target(name)
table(
    "dim_validator",
    "epoch_start_date_time DateTime, validator_index UInt32, withdrawal_address Nullable(String), "
    "credential_type LowCardinality(String)",
    "ReplacingMergeTree(epoch_start_date_time) ORDER BY validator_index",
)
table(
    "dim_validator_attribution",
    "updated_date_time DateTime, validator_index UInt32, from_epoch UInt32, to_epoch Nullable(UInt32), "
    "organisation LowCardinality(String), allocator LowCardinality(String), operator_organisation LowCardinality(String), "
    "operator String, principal LowCardinality(String), custodian LowCardinality(String)",
    "ReplacingMergeTree(updated_date_time) ORDER BY (validator_index, from_epoch)",
)
table(
    "fct_validator_event",
    "slot UInt32, slot_start_date_time DateTime, epoch_start_date_time DateTime, validator_index UInt32, "
    "event_type LowCardinality(String)",
    "ReplacingMergeTree ORDER BY (validator_index, slot_start_date_time, event_type)",
)
table(
    "fct_validator_balance_daily",
    "updated_date_time DateTime, day_start_date Date, validator_index UInt32, effective_balance Nullable(UInt64), "
    "status LowCardinality(String)",
    "ReplacingMergeTree(updated_date_time) ORDER BY (validator_index, day_start_date)",
)
table(
    "canonical_beacon_validators",
    "meta_network_name String, epoch_start_date_time DateTime, `index` UInt32, effective_balance Nullable(UInt64)",
    "ReplacingMergeTree ORDER BY (meta_network_name, epoch_start_date_time, `index`)",
)
table(
    "fct_validator_operation_daily",
    "updated_date_time DateTime, day_start_date Date, operation LowCardinality(String), amount Nullable(UInt64)",
    "ReplacingMergeTree(updated_date_time) ORDER BY (day_start_date, operation)",
)
BALANCES = "updated_date_time, day_start_date, validator_index, effective_balance, status"

# index: (address, ETH, organisation, operator)
validators = {
    # An address with three small validators, a large one and one that holds just enough not to be small
    1: ("0xa", 32, "a", "x"), 2: ("0xa", 33, "a", "x"), 3: ("0xa", 32, "a", "x"), 4: ("0xa", 2048, "a", "x"), 5: ("0xa", 512, "a", "x"),
    # Alone at its address, and alone in its attribution there
    6: ("0xb", 32, "b", "x"), 7: ("0xc", 32, "b", "x"), 8: ("0xc", 32, "b", "y"),
    # Mostly consolidated: two that average 64 ETH
    9: ("0xd", 32, "c", "x"), 10: ("0xd", 96, "c", "x"),
    # No attribution, one with 0x00 credentials until the third day and one with them until after all of this
    11: ("0xe", 32, "", ""), 12: ("0xe", 32, "", ""), 13: ("0xe", 32, "", ""), 14: ("0xe", 32, "", ""),
    # A source that holds 2,048 ETH
    15: ("0xa", 2048, "a", "x"),
    # Left alone by one that asked to exit
    16: ("0xf", 32, "d", "x"), 17: ("0xf", 32, "d", "x"),
    18: ("0xb", 40, "b", "z"),
}
insert("dim_validator", "epoch_start_date_time, validator_index, withdrawal_address, credential_type",
       [(START + 9 * DAY, i, a, "0x00" if i == 14 else "0x01") for i, (a, _, _, _) in validators.items()])
insert("dim_validator_attribution", "updated_date_time, validator_index, from_epoch, to_epoch, organisation, operator_organisation, operator",
       [(1, 1, 0, 900, "before", "z", "z"), (1, 1, 900, None, "a", "o", "x")]
       + [(1, i, 0, None, o, o and "o", x) for i, (_, _, o, x) in validators.items() if i != 1])
asked = {
    2: snapshot(0),  # the last slot of the first day's snapshot
    3: snapshot(0) + 1,  # the first after it
    1: snapshot(28),  # the last of the 28 days, and
    12: snapshot(28) + 1,  # just past them
    15: snapshot(1),
}
insert("fct_validator_event", "slot, slot_start_date_time, epoch_start_date_time, validator_index, event_type",
       [event(i, "consolidation_source", slot) for i, slot in asked.items()]
       + [event(13, "bls_to_execution_change", snapshot(1) + 1), event(17, "voluntary_exit", snapshot(0) - 9),
          event(17, "exit_request", snapshot(0) - 9), event(18, "voluntary_exit", snapshot(0) - 8)])


def status(i, day):
    if i in asked and asked[i] <= snapshot(day):
        return "active_exiting" if day < 3 or i in (1, 12) else "exited_unslashed" if day < 6 else "withdrawal_done"
    return "active_exiting" if i in (17, 18) else "active_ongoing"


# Rows a later one replaces go in first, as ClickHouse drops duplicates within an insert
insert("fct_validator_balance_daily", BALANCES, [(0, START // DAY + d, i, 9 * ETH, "active_ongoing") for d in (0, 3, 28) for i in (1, 2, 11, 17)])
insert("fct_validator_balance_daily", BALANCES,
       [(1, START // DAY + day, i, 0 if status(i, day) == "withdrawal_done" else eth * ETH, status(i, day))
        for day in range(-20, 36) for i, (_, eth, _, _) in validators.items()])

# One validator that is never active and only has withdrawals, on every day the models may look at
electra = 1_741_132_800  # 5 March 2025, on Sepolia
covered = (START + 38 * DAY - electra) // DAY + 1
print(f"INSERT INTO fct_validator_balance_daily ({BALANCES}) SELECT 1, toDate({electra}) + number, 99, 0, 'pending_initialized' "
      f"FROM numbers({covered});")
print("INSERT INTO fct_validator_event (slot, slot_start_date_time, epoch_start_date_time, validator_index, event_type) "
      f"SELECT 0, {electra} + number * {DAY}, {electra} + number * {DAY}, 99, 'withdrawal_partial' FROM numbers({covered});")
BALANCE_DAYS, EVENT_DAYS = "fct_validator_balance_daily", "fct_validator_event"


def held(model, position, start, end, only=None, genesis=GENESIS, dim=None):
    """A guard's condition as a value, since the client exits with 0 when an expected error doesn't come"""
    guard = re.sub(r"--[^\n]*\n", "", statements(model, 1000, start, end)[position])
    guard = re.sub(r"throwIf\((.*),\s*'[^']*'\s*\);", r"(\1)", guard, flags=re.S)
    guard = guard.replace(str(GENESIS), str(genesis))
    if dim:
        guard = guard.replace("(SELECT max(epoch_start_date_time) FROM `dim_validator`)", f"toDateTime({dim})")
    if only:
        name, condition = only
        guard = guard.replace(f"FROM {name}", f"FROM (SELECT * FROM {name} WHERE {condition})")
    return guard


def without(name, day):
    return name, f"toDate({'day_start_date' if name == BALANCE_DAYS else 'slot_start_date_time'}) != toDate({day})"


for end, value in ((START + 9 * DAY, 0), (START + 9 * DAY + 1, 1)):
    expect(held(UPTAKE, 0, START, end), value, "A run past the latest epoch of dim_validator must be held, and no other")
for end, value in ((START + 9 * DAY, 0), (START + 10 * DAY, 1)):
    expect(held(UPTAKE, 1, START, end), value, "A run whose 28 days are not there yet must be held, and no other")
for name, days in (
    (BALANCE_DAYS, ((START - DAY, 0), (START, 1), (START + 28 * DAY, 1), (START + 29 * DAY, 1), (START + 30 * DAY, 0))),
    (EVENT_DAYS, ((electra, 1), (START - DAY, 1), (START + 28 * DAY, 1), (START + 29 * DAY, 1), (START + 30 * DAY, 0))),
):
    for day, value in days:
        expect(held(UPTAKE, 1, START + 60, START + 120, without(name, day)), value,
               "Every day read must be there, and the one after the 28 days, which completes the last")
for name, first in ((BALANCE_DAYS, 15), (EVENT_DAYS, 1)):
    for day, value in ((-first - 1, 0), (-first, 1), (0, 1), (1, 1), (2, 0)):
        expect(held(MOVEMENT, 0, START + 60, START + DAY + 60, without(name, START + day * DAY)), value,
               "Balances from 15 days before and events from the day before must be there")
for model, position, name, genesis in ((UPTAKE, 1, EVENT_DAYS, START - 5 * DAY), (MOVEMENT, 0, BALANCE_DAYS, START - 5 * DAY), (MOVEMENT, 0, EVENT_DAYS, START)):
    for day, value in ((genesis - DAY, 0), (genesis, 1)):
        expect(held(model, position, START + 60, START + 120, without(name, day), genesis), value, "Days before genesis must not be waited for")
# An interval whose 28 days ended long before the state in dim_validator
old = (UPTAKE, 1, START - 40 * DAY, START - 40 * DAY + 60)
expect(held(*old, without(EVENT_DAYS, START)), 1, "No day of credential changes up to the state in dim_validator may be missing")
for dim, value in ((START + 9 * DAY, 0), (START + 9 * DAY + 384, 1)):
    expect(held(*old, (EVENT_DAYS, f"slot_start_date_time <= {START + 9 * DAY}"), dim=dim), value,
           "Events must reach the state in dim_validator within its day")
rows = (f"SELECT (consolidatable_effective_balance / {ETH}, queued_effective_balance / {ETH}, requested_effective_balance_next_28d / {ETH}) "
        f"FROM {UPTAKE} FINAL WHERE day_start_date = {date('%d')} AND organisation = '%s' AND operator_organisation = '%s'")
for bounds, task in (((START + 3600, START + 7200), 1000), ((START + 3600, START + 4 * DAY), 2000)):
    render(UPTAKE, task, *bounds)
    expect(rows % (0, "a", "o"), "(64, 33, 64)", "A request at the snapshot must be queued, and later ones asked for up to 28 days on")
    expect(rows % (0, "b", "o"), "(0, 0, 0)", "Validators at other addresses or under other attributions must not count together")
    expect(rows % (0, "c", "o"), "(0, 0, 0)", "A group that averages 64 ETH must have none left")
    expect(rows % (0, "d", "o"), "(0, 0, 0)", "A validator that asked to exit must not count, nor the one it leaves alone")
    expect(rows % (0, "unknown", "unknown"), "(64, 0, 0)", "Validators must only count once their 0x00 credentials are gone, and requests past 28 days not at all")
expect(rows % (1, "a", "o"), "(32, 65, 32)", "One small validator beside a large one must still count once the others left")
expect(rows % (4, "a", "o"), "(32, 65, 32)", "Sources must stay queued after they exit")
expect(rows % (2, "unknown", "unknown"), "(96, 0, 32)", "A credential change must count from its own day on")
expect(f"SELECT (uniqExact(day_start_date), countIf(organisation = 'before')) FROM {UPTAKE}", "(5, 0)",
       "Only days the bounds touch are written, under the current attribution")

insert("dim_validator_attribution", "updated_date_time, validator_index, from_epoch, to_epoch, organisation, operator_organisation, operator",
       [(2, i, 0, 1, "", "", "") for i in range(11, 15)] + [(2, i, 1, None, "e", "o", "x") for i in range(11, 15)])
render(UPTAKE, 3000, START, START + 1)
expect(rows % (0, "e", "o"), "(64, 0, 0)", "A recount must go by the current attribution")
expect(rows % (0, "unknown", "unknown"), "(0, 0, 0)", "An entity a recount drops must go to zero")
expect(f"SELECT max(updated_date_time) FROM {UPTAKE} FINAL WHERE day_start_date = {date(1)}", "toDateTime(2000)",
       "Other days must be left alone")

# index: days its balance is known from, when it activated, and what it held from then on
new = {
    20: (-2, 0, {0: 32, 1: 2048}),  # activated on the first day after two pending, topped up on the next
    21: (0, 1, {1: 1024}),
    22: (-1, -1, {-1: 32}),
    23: (-20, -15, {-15: 32}),
    24: (-20, -20, {-20: 31}),
}
insert("fct_validator_balance_daily", BALANCES, [(0, START // DAY + d, i, 9 * ETH, "active_ongoing") for d, i in ((-1, 20), (1, 21))])
insert("fct_validator_balance_daily", BALANCES,
       [(1, START // DAY + day, i, (max((d, e) for d, e in held.items() if d <= day)[1] if day >= active else 32) * ETH,
         ("active_slashed" if i == 24 else "active_ongoing") if day >= active else "pending_queued" if day == active - 1 else "pending_initialized")
        for i, (known, active, held) in new.items() for day in range(known, 17)])
exit_epoch = GENESIS + (snapshot(0) - 9) // 32 * 384
insert("canonical_beacon_validators", "meta_network_name, epoch_start_date_time, `index`, effective_balance",
       [("mainnet", exit_epoch, 17, 64 * ETH), ("mainnet", exit_epoch, 18, 40 * ETH), ("mainnet", exit_epoch + 384, 18, 32 * ETH),
        ("mainnet", exit_epoch, 6, 32 * ETH), ("hoodi", exit_epoch, 18, 8 * ETH)])
insert("fct_validator_operation_daily", "updated_date_time, day_start_date, operation, amount", [(0, START // DAY, "deposit", 5 * ETH)])
insert("fct_validator_operation_daily", "updated_date_time, day_start_date, operation, amount",
       [(1, START // DAY, "deposit", 32 * ETH), (1, START // DAY, "top_up", 3 * ETH), (1, START // DAY, "withdrawal_full", 64 * ETH),
        (1, START // DAY, "exit_request", None), (1, START // DAY + 1, "deposit", 7 * ETH)])
arrays = ("(arraySlice(arrayMap(x -> x / 1000000000, activated_effective_balances), 1, 3), "
          "arraySlice(arrayMap(x -> x / 1000000000, activated_large_effective_balances), 1, 3))")
rows = f"SELECT %s FROM {MOVEMENT} FINAL WHERE day_start_date = {date('%d')}"
for bounds, task in (((START + DAY + 60, START + DAY + 120), 1000), ((START + 3600, START + 15 * DAY + 60), 2000)):
    render(MOVEMENT, task, *bounds)
    expect(rows % (arrays, 1), "([1024, 2048, 32], [1024, 2048, 0])", "Stake must be what it is on the day, by days since activation")
    expect(rows % (f"(requested_consolidation_effective_balance / {ETH}, exit_effective_balance, deposit_amount / {ETH})", 1), "(32, 0, 7)",
           "A request after the snapshot must count the next day, large sources never, and a day without exits as zero")
expect(rows % (arrays, 0), "([32, 32, 0], [0, 0, 0])", "Validators must count from the day they are no longer pending")
expect(rows % ("arraySum(activated_effective_balances)", 0), 64 * ETH, "Those activated 15 days ago must not count")
expect(rows % ("(activated_effective_balances[15], length(activated_effective_balances))", 14), f"({2048 * ETH}, 15)",
       "Validators must count until 14 days after they activated")
expect(rows % ("arraySum(activated_effective_balances)", 15), 1024 * ETH, "And no longer")
expect(rows % (f"(requested_consolidation_effective_balance / {ETH}, exit_effective_balance / {ETH}, deposit_amount / {ETH})", 0), "(33, 104, 35)",
       "A request at the snapshot must count that day, an exit once with the stake it had then, and deposits with top-ups")
expect(rows % (f"(active_validator_count, active_effective_balance / {ETH})", 3),
       f"({len(validators) - 3 + len(new)}, {sum(e for i, (_, e, _, _) in validators.items() if i not in (2, 3, 15)) + 2048 + 1024 + 32 + 32 + 31})",
       "Validators that left must not count as active")
