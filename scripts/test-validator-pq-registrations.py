"""Check which PQ registration requests count, and what the planned consolidations leave each group with.

The tables are Distributed and read over the network, as in production, so this needs a server. Run
from the repository root with
python3 scripts/test-validator-pq-registrations.py | clickhouse client --multiquery
"""

import re
from pathlib import Path

REQUESTS = "int_validator_pq_registration_request"
DAILY = "fct_validator_pq_registration_by_withdrawal_address_daily"
CONTRACT = "0x00000000000000000000000000000000000A8483"
EPOCH = 1000
NOON = 1_797_811_200 + 43_200
FIRST_BLOCK = 5000
ETH = 10**9


def table(name, columns, engine):
    print(f"CREATE TABLE {name}_local ({columns}) ENGINE = {engine};")
    print(f"CREATE TABLE {name} AS {name}_local ENGINE = Distributed('default', currentDatabase(), {name}_local);")


def migrated(name):
    migration = next(
        text for text in (p.read_text() for p in sorted(Path("migrations").glob("*.up.sql"), reverse=True))
        if f"CREATE TABLE {name}_local ON CLUSTER" in text
    )
    ddl = migration.split(f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' (")[1]
    columns, engine = ddl.split(") ENGINE", 1)
    version = re.search(r"'{replica}',\s*`(\w+)`", engine)[1]
    key = engine.split("ORDER BY ")[1].splitlines()[0]
    table(name, columns, f"ReplacingMergeTree({version}) ORDER BY {key}")


def render(model, task, start=0, end=0, contract=CONTRACT):
    sql = Path(f"models/transformations/{model}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", model)
    sql = re.sub(r"{{ if eq \.env\.NETWORK .*?}}(.*?){{ end }}", r"\1", sql, flags=re.S)
    values = {
        ".task.start": task, ".bounds.start": start, ".bounds.end": end, ".env.NETWORK": "mainnet",
        'default "" .env.VALIDATOR_PQ_REGISTRATION_CONTRACT': contract,
    }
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
    return f"0x{n:040x}"


def pubkey(n):
    return f"0x{n:096x}"


def pq_key(n):
    return "0x" + f"{n:02x}" * 40


def record(sender, validator, pq_data, sweep_threshold):
    return address(sender) + pubkey(validator)[2:] + pq_data + f"{sweep_threshold:04x}"


def register(sender, validator, key, sweep_threshold=0):
    return record(sender, validator, pq_key(key)[2:] + "ee" * 40, sweep_threshold)


def consolidate(sender, validator, into, sweep_threshold=0):
    return record(sender, validator, "00" * 32 + pubkey(into)[2:], sweep_threshold)


print("SET distributed_foreground_insert = 1, prefer_localhost_replica = 0;")
for name in (REQUESTS, DAILY, "dim_validator", "dim_validator_attribution"):
    migrated(name)
table(
    "canonical_execution_logs",
    "updated_date_time DateTime DEFAULT 1, meta_network_name LowCardinality(String), block_number UInt64, "
    "transaction_hash FixedString(66), log_index UInt32, address String, topic0 String, data Nullable(String)",
    "ReplacingMergeTree(updated_date_time) ORDER BY (block_number, meta_network_name, transaction_hash, log_index)",
)
table(
    "canonical_execution_block",
    "updated_date_time DateTime DEFAULT 1, meta_network_name LowCardinality(String), block_number UInt64, "
    "block_date_time DateTime64(3)",
    "ReplacingMergeTree(updated_date_time) ORDER BY (block_number, meta_network_name)",
)

# index: (address, status, credentials, ETH, organisation)
validators = {
    1: (1, "active_ongoing", "0x01", 32, "a"),
    2: (1, "active_ongoing", "0x01", 32, "a"),
    3: (1, "active_ongoing", "0x01", 32, "a"),
    4: (1, "active_ongoing", "0x01", 32, "a"),
    5: (1, "active_ongoing", "0x01", 32, "a"),
    6: (1, "active_ongoing", "0x01", 32, "a"),
    7: (1, "active_ongoing", "0x01", 32, "a"),
    8: (1, "active_exiting", "0x01", 32, "a"),
    9: (1, "active_ongoing", "0x02", 40, "b"),
    10: (1, "active_ongoing", "0x02", 1000, "b"),
    11: (1, "active_ongoing", "0x02", 1000, "b"),
    12: (2, "active_ongoing", "0x01", 32, "c"),
    13: (2, "active_ongoing", "0x01", 32, "c"),
    14: (2, "active_ongoing", "0x01", 32, "c"),
    15: (2, "active_ongoing", "0x01", 32, "c"),
    16: (2, "active_ongoing", "0x02", 2040, "c"),
    17: (2, "active_ongoing", "0x02", 100, "c"),
    18: (2, "active_ongoing", "0x01", 32, "c"),
    19: (2, "active_ongoing", "0x01", 32, "c"),
    20: (2, "active_ongoing", "0x01", 32, "c"),
    21: (2, "active_ongoing", "0x01", 32, "c"),
    22: (3, "active_ongoing", "0x01", 32, "d"),
    23: (3, "active_ongoing", "0x01", 32, "d"),
    24: (3, "active_ongoing", "0x02", 32, "d"),
    25: (4, "pending_queued", "0x01", 32, "e"),
    26: (None, "active_ongoing", "0x00", 32, "f"),
    27: (5, "active_ongoing", "0x01", 32, "f"),
    28: (5, "active_exiting", "0x01", 32, "f"),
    29: (5, "exited_unslashed", "0x01", 32, "f"),
    30: (6, "active_ongoing", "0x01", 32, ""),
    31: (2, "active_ongoing", "0x01", 32, "c"),
    32: (7, "active_ongoing", "0x02", 2000, "g"),
    33: (7, "active_ongoing", "0x01", 32, "g"),
    34: (10, "active_ongoing", "0x01", 32, "h"),
    35: (11, "active_ongoing", "0x02", 2000, "i"),
    36: (11, "active_ongoing", "0x02", 2048, "i"),
    37: (11, "active_ongoing", "0x02", 100, "i"),
    38: (12, "pending_queued", "0x01", 32, "j"),
    39: (12, "active_ongoing", "0x02", 2000, "j"),
    40: (12, "active_ongoing", "0x02", 48, "j"),
    41: (12, "pending_queued", "0x01", 32, "j"),
    42: (12, "active_ongoing", "0x02", 100, "j"),
    43: (12, "active_ongoing", "0x01", 32, "j"),
    44: (13, "pending_queued", "0x02", 100, "k"),
    45: (13, "active_ongoing", "0x01", 32, "k"),
    46: (13, "active_exiting", "0x02", 100, "k"),
    47: (13, "active_ongoing", "0x01", 32, "k"),
    48: (13, "active_ongoing", "0x01", 32, "k"),
}


def snapshot(epoch, time, exiting=()):
    insert(
        "dim_validator",
        "epoch, epoch_start_date_time, validator_index, pubkey, credential_type, withdrawal_address, status, effective_balance, exit_epoch",
        [
            (epoch, time, i, pubkey(i), prefix, a and address(a), "active_exiting" if i in exiting else status, eth * ETH,
             epoch + 9 if i in exiting or "exit" in status else None)
            for i, (a, status, prefix, eth, _) in validators.items()
        ],
    )


snapshot(EPOCH, NOON)
insert(
    "dim_validator_attribution",
    "updated_date_time, validator_index, from_epoch, to_epoch, organisation, operator_organisation",
    [(1, 1, 0, 900, "before", "x"), (1, 1, 900, None, "a", "x")]
    + [(1, i, 0, None, o, "x") for i, (*_, o) in validators.items() if o and i != 1],
)

# One request per block, in this order
requests = [
    register(1, 1, 0x11),
    register(1, 1, 0x12, 100),
    consolidate(1, 2, into=1),
    consolidate(1, 3, into=1),
    consolidate(1, 4, into=1),
    register(1, 5, 0x15),
    consolidate(1, 6, into=5),
    consolidate(1, 8, into=1),
    register(1, 9, 0x19),
    consolidate(1, 10, into=9),
    consolidate(1, 11, into=9),
    consolidate(2, 12, into=9),
    consolidate(2, 13, into=7),
    register(9, 14, 0x14),
    register(2, 15, 0x15),
    register(2, 16, 0x16, 9000),
    register(2, 17, 0x17, 64),
    consolidate(2, 18, into=16),
    consolidate(2, 31, into=17),
    register(2, 19, 0x20),
    consolidate(2, 19, into=19),
    consolidate(2, 20, into=21),
    register(2, 21, 0x21),
    register(3, 23, 0x23),
    consolidate(3, 22, into=23),
    register(3, 24, 0x24),
    consolidate(3, 23, into=24),
    register(4, 25, 0x25),
    register(0, 26, 0x26),
    register(5, 28, 0x28),
    consolidate(5, 27, into=28),
    register(5, 29, 0x29),
    register(6, 30, 0x30),
    register(6, 999, 0x31),
    consolidate(10, 34, into=32),
    register(7, 32, 0x32),
    consolidate(7, 33, into=32),
    consolidate(10, 34, into=32),
    consolidate(7, 33, into=32),
    register(11, 35, 0x35, 4096),
    consolidate(11, 36, into=35),
    consolidate(11, 37, into=35),
    register(12, 39, 0x39),
    consolidate(12, 38, into=39),
    consolidate(12, 40, into=39),
    register(12, 42, 0x42),
    consolidate(12, 41, into=42),
    consolidate(12, 43, into=42, sweep_threshold=64),
    register(13, 44, 0x44),
    consolidate(13, 45, into=44),
    register(13, 46, 0x46),
    consolidate(13, 47, into=46),
    register(13, 48, 0x48),
]
LAST_BLOCK = FIRST_BLOCK + len(requests)
late = register(1, 7, 0x07)
block_time = lambda n: NOON if n == LAST_BLOCK else NOON - 12 * (LAST_BLOCK - n)
log = lambda n, data, network="mainnet", contract=CONTRACT.lower(), index=3: (network, n, f"0x{n:064x}", index, contract, "0x", data)
insert(
    "canonical_execution_logs", "meta_network_name, block_number, transaction_hash, log_index, address, topic0, data",
    [log(FIRST_BLOCK + i, data) for i, data in enumerate([*requests, late])]
    + [
        log(FIRST_BLOCK, register(1, 7, 0x08), network="hoodi"),
        log(FIRST_BLOCK, register(1, 7, 0x08), contract=address(8), index=4),
        log(FIRST_BLOCK, register(1, 7, 0x08), contract="", index=5),
        log(FIRST_BLOCK, "0x" + "ab" * 108, index=6),
    ],
)
insert(
    "canonical_execution_block", "meta_network_name, block_number, block_date_time",
    [("mainnet", n, block_time(n) * 1000) for n in range(FIRST_BLOCK, LAST_BLOCK + 1)] + [("hoodi", FIRST_BLOCK, 1)],
)

render(REQUESTS, 1500, FIRST_BLOCK, LAST_BLOCK, contract="")
render(DAILY, 1500)
expect(f"SELECT (SELECT count() FROM {REQUESTS}) + (SELECT count() FROM {DAILY})", 0, "Without the address of the contract nothing must be written")

render(REQUESTS, 2000, FIRST_BLOCK, FIRST_BLOCK + 9)
render(REQUESTS, 2000, FIRST_BLOCK + 10, LAST_BLOCK)
render(REQUESTS, 2100, FIRST_BLOCK + 10, LAST_BLOCK)
expect(f"SELECT count() FROM {REQUESTS} FINAL", len(requests) + 1, "Each log of the contract on this network must be one row")
decoded = (
    "SELECT (toUnixTimestamp(block_date_time), transaction_hash, log_index, source_address, validator_pubkey, kind, pq_pubkey, target_pubkey, sweep_threshold) "
    f"FROM {REQUESTS} FINAL WHERE block_number = %d"
)
expect(decoded % (FIRST_BLOCK + 1),
       (block_time(FIRST_BLOCK + 1), f"0x{FIRST_BLOCK + 1:064x}", 3, address(1), pubkey(1), "registration", pq_key(0x12), "", 100),
       "A registration must be decoded, with a big-endian threshold")
expect(decoded % (FIRST_BLOCK + 2),
       (block_time(FIRST_BLOCK + 2), f"0x{FIRST_BLOCK + 2:064x}", 3, address(1), pubkey(2), "consolidation", "", pubkey(1), 0),
       "A consolidation must be decoded")

render(DAILY, 2000)
row = (
    "SELECT (active_validator_count, active_effective_balance / 1e9, registered_validator_count, registered_effective_balance / 1e9, "
    "consolidation_source_count, consolidation_source_effective_balance / 1e9, consolidation_moved_effective_balance / 1e9, "
    "consolidation_target_effective_balance / 1e9, ignored_request_count, arrayMap(b -> b / 1e9, planned_effective_balances)) "
    f"FROM {DAILY} FINAL WHERE withdrawal_address = '%s' AND organisation = '%s'"
)
# 1 registered again with a cap of 100 ETH, so 68 of the 96 ETH sent to it fit. 5 has 0x01 credentials and no
# threshold, so nothing fits. 8 is exiting.
expect(row % (address(1), "a"), "(8, 256, 2, 64, 4, 128, 68, 68, 1, [100])",
       "A target must be filled up to its threshold, and a 0x01 target without one must stay at 32 ETH")
# 9 has 0x02 credentials and no threshold, so 2008 of the 2032 ETH sent to it fit: all of 10 and 11, and 8 ETH of 12
expect(row % (address(1), "b"), "(3, 2040, 1, 40, 2, 2000, 2000, 2008, 0, [2048])",
       "A 0x02 target without a threshold must be filled up to 2048 ETH, from other groups too")
# Registered: 16 (2040 ETH, its threshold is out of range, so its cap is 2048), 17 (its threshold is below its 100 ETH,
# so nothing fits), 19 (its later consolidation into itself is invalid) and 21. Sources: 12 (8 ETH into 9), 18 (8 ETH
# into 16) and 31 (nothing into 17). Ignored: 13 (target not registered), 14 (wrong sender), 15 (key of 5), 19 and 20
# (its target registered later).
expect(row % (address(2), "c"), "(11, 2428, 4, 2204, 3, 96, 16, 8, 5, [2048, 100])",
       "Invalid requests must be counted as ignored and change nothing")
# 23 is no longer registered for itself, so 22 stays where it is
expect(row % (address(3), "d"), "(3, 96, 1, 32, 1, 32, 32, 32, 1, [64])",
       "A consolidation must not apply if its target is now to be consolidated itself")
expect(row % (address(6), "unknown"), "(1, 32, 1, 32, 0, 0, 0, 0, 0, [])", "A validator without attribution must be unknown")
# 32 has room for 48 ETH. 33 made the first valid request and repeats it last, so all of its 32 ETH fit, and 16 ETH of
# 34, whose first request came before 32 registered.
expect(row % (address(7), "g"), "(2, 2032, 1, 2000, 1, 32, 32, 48, 0, [2048])",
       "A source that repeats its request must keep its place in the order")
expect(row % (address(10), "h"), "(1, 32, 0, 0, 1, 32, 16, 0, 1, [])",
       "An invalid request must not give a source a place in the order")
# 35 has room for 2096 ETH: all of 36, and 48 ETH of 37
expect(row % (address(11), "i"), "(3, 4148, 1, 2000, 2, 2148, 2096, 2096, 0, [4096])",
       "A target with a threshold above 2048 ETH must be filled up to it")
# 39 has room for exactly the 48 ETH of 40, behind the pending 38. 42 has room for the pending 41 and for 43, whose
# request has a threshold.
expect(row % (address(12), "j"), "(4, 2180, 2, 2100, 1, 48, 48, 48, 1, [2048, 100])",
       "A pending source must move nothing and take no room, and a consolidation with a threshold must be ignored")
# Ignored: 45 (its target 44 is pending), 46 (exiting) and 47 (its target is 46)
expect(row % (address(13), "k"), "(4, 196, 1, 32, 0, 0, 0, 0, 3, [])",
       "A consolidation into a registered target that is pending or exiting must be ignored")
expect(f"SELECT (count(), sum(consolidation_moved_effective_balance) = sum(consolidation_target_effective_balance)) FROM {DAILY} FINAL",
       "(10, true)", "Pending validators and groups with only ignored requests must have no row, and what leaves sources must reach targets")

snapshot(EPOCH + 1, NOON + 384, exiting=[30])
render(DAILY, 3000)
expect(row % (address(6), "unknown"), "(1, 32, 0, 0, 0, 0, 0, 0, 1, [])", "A group with nothing registered any more must be written as zero")
expect(row % (address(1), "a"), "(8, 256, 3, 96, 4, 128, 68, 68, 1, [100])", "A request must count from the first snapshot after its block")
expect(f"SELECT (count(), min(epoch), uniqExact(day_start_date)) FROM {DAILY} FINAL", f"(10, {EPOCH + 1}, 1)", "Every row of the day must be rewritten")
