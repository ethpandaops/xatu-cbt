"""Check that the gas models charge each block the prices of its fork, before and after Glamsterdam.

Run from the repository root with
python3 scripts/test-glamsterdam-gas-models.py | clickhouse local --multiquery

The transactions and opcode rows after the fork are real ones from Hoodi, so their totals are what the chain charged.
"""

import re
from pathlib import Path

AGG = "canonical_execution_transaction_structlog_agg"
FRAME = "int_transaction_call_frame"
OPCODE = "int_transaction_call_frame_opcode_gas"
OPCODE_RESOURCE = "int_transaction_call_frame_opcode_resource_gas"
RESOURCE = "int_transaction_resource_gas"
ACCESS_LIST = "fct_transaction_access_list_daily"
CONTRACT, BLOCK_CONTRACT = "int_block_transaction_contract_gas", "int_block_contract_gas"
RESOURCES = ("compute", "memory", "address_access", "state_growth", "history", "bloom_topics", "block_size")
BEFORE, AFTER = 100, 200
SENDER, ACCOUNT, CALLED, PRECOMPILE = "0x5b11", "0x10a2", "0xca11", f"0x{1:040x}"


def target(name):
    """The table as the migrations leave it, because the models insert by position."""
    migrations = [path.read_text() for path in sorted(Path("migrations").glob("*.up.sql"))]
    create = rf"CREATE TABLE {name}_local ON CLUSTER '\{{cluster\}}' \((.*?)\n\) ENGINE.*?\nORDER BY (\([^)]*\))"
    columns, key = next(match for match in (re.search(create, text, re.S) for text in migrations) if match).groups()
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};")
    for statement in re.findall(rf"^ALTER TABLE {name}_local ON CLUSTER .*?;$", "\n".join(migrations), re.M | re.S):
        if "ADD COLUMN" in statement:
            print(statement.replace(f"{name}_local ON CLUSTER '{{cluster}}'", name))


def source(name, key, columns):
    print(f"CREATE TABLE {name} (updated_date_time DateTime DEFAULT 10, {columns}, "
          f"meta_network_name String DEFAULT 'hoodi') ENGINE=ReplacingMergeTree ORDER BY ({key});")


def run(name):
    sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[2]
    sql = re.sub(r'{{ index \.dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
    for template, value in {
        "`{{ .self.database }}`.`{{ .self.table }}`": name,
        "{{ .task.start }}": "1000",
        "{{ .bounds.start }}": "1",
        "{{ .bounds.end }}": "999",
        "{{ .env.NETWORK }}": "hoodi",
        '{{ default "0" .env.PRAGUE_BLOCK_NUMBER }}': "0",
    }.items():
        sql = sql.replace(template, value)
    if "{{" in sql:
        raise ValueError(f"{name} has template syntax this check cannot render")
    print(sql.rstrip().rstrip(";") + ";")


def insert(name, columns, rows):
    print(f"INSERT INTO {name} ({columns}) VALUES {', '.join(rows)};")


def sql(value):
    return "NULL" if value is None else f"'{value}'" if isinstance(value, str) else str(value)


def values(*items):
    return f"({', '.join(sql(item) for item in items)})"


def check(query, expected, message):
    # As text, because a NULL state gas is an answer here and = never matches one.
    print(f"SELECT throwIf(ifNull(toString(({query})), 'no row') != toString({expected}), '{message}');")


target(FRAME)
target(OPCODE)
target(OPCODE_RESOURCE)
target(RESOURCE)
target(ACCESS_LIST)
target(CONTRACT)
target(BLOCK_CONTRACT)
source(AGG, "block_number, transaction_hash, call_frame_id, operation",
       "block_number UInt64, transaction_hash FixedString(66), transaction_index UInt32 DEFAULT 0, "
       "call_frame_id UInt32, parent_call_frame_id Nullable(UInt32), depth UInt32 DEFAULT 0, "
       "target_address Nullable(String), call_type String DEFAULT '', operation String, "
       "opcode_count UInt64, error_count UInt64 DEFAULT 0, gas UInt64, "
       "gas_cumulative UInt64 DEFAULT gas, memory_words_sum_before UInt64 DEFAULT 0, "
       "memory_words_sum_after UInt64 DEFAULT 0, memory_words_sq_sum_before UInt64 DEFAULT 0, "
       "memory_words_sq_sum_after UInt64 DEFAULT 0, memory_expansion_gas UInt64 DEFAULT 0, "
       "cold_access_count UInt64 DEFAULT 0, gas_refund Nullable(UInt64) DEFAULT 0, intrinsic_gas Nullable(UInt64), "
       "state_gas Nullable(UInt64)")
source("canonical_execution_transaction", "block_number, transaction_hash",
       "block_number UInt64, transaction_hash FixedString(66), "
       "transaction_index UInt32 DEFAULT 0, from_address String, to_address Nullable(String), value UInt256, "
       "input Nullable(String), success Bool DEFAULT true, gas_used UInt64, n_input_bytes UInt32, "
       "n_input_zero_bytes UInt32, n_input_nonzero_bytes UInt32, n_access_list_addresses Nullable(UInt32), "
       "access_list_storage_keys Array(String)")
source("canonical_execution_traces", "block_number, transaction_hash, internal_index",
       "block_number UInt64, transaction_hash FixedString(66), internal_index UInt32, "
       "action_input String, action_type String, result_address Nullable(String), result_code Nullable(String)")
source("canonical_execution_block", "block_number", "block_number UInt64, slot_number Nullable(UInt64)")
source("int_execution_block_by_date", "block_number", "block_number UInt64, block_date_time DateTime")

insert("canonical_execution_block", "block_number, slot_number", [values(BEFORE, None), values(AFTER, 4400000)])
insert("int_execution_block_by_date", "block_number, block_date_time",
       [values(BEFORE, "2026-12-01 01:00:00"), values(AFTER, "2026-12-01 02:00:00")])


def transaction(block, name, used, intrinsic, floor, resources, to=ACCOUNT, value=0, zero=0, nonzero=0, addresses=0,
                keys=0, outside=0, outside_state=0, opcodes=(), code_size=0):
    """Insert one transaction and check what the models make of it.

    An opcode is (name, gas, state gas, cold accesses, memory words added at 3 gas each). outside is what
    structlog_agg's root row has beyond its opcodes, and code_size the deployed code the model charges for before
    the fork.
    """
    state = None if block == BEFORE else outside_state + sum(opcode[2] for opcode in opcodes)
    gas = outside + sum(opcode[1] for opcode in opcodes)
    insert("canonical_execution_transaction", "block_number, transaction_hash, from_address, to_address, value, "
           "gas_used, n_input_bytes, n_input_zero_bytes, n_input_nonzero_bytes, n_access_list_addresses, "
           "access_list_storage_keys",
           [f"({block}, '{name}', '{SENDER}', {sql(to)}, {value}, {used}, {zero + nonzero}, {zero}, {nonzero}, "
            f"{addresses}, arrayResize(['0x00'], {keys}))"])
    insert("canonical_execution_traces", "block_number, transaction_hash, internal_index, action_input, action_type, "
           "result_address, result_code",
           [values(block, name, 1, "0x", "call" if to else "create", to or ACCOUNT, "0x" + "00" * code_size)])
    insert(AGG, "block_number, transaction_hash, call_frame_id, target_address, operation, opcode_count, gas, "
           "intrinsic_gas, state_gas", [values(block, name, 0, to, "", len(opcodes), gas, intrinsic, state)])
    for opcode, opcode_gas, opcode_state, cold, words in opcodes:
        insert(AGG, "block_number, transaction_hash, call_frame_id, operation, opcode_count, gas, state_gas, "
               "cold_access_count, memory_words_sum_after, memory_words_sq_sum_after",
               [values(block, name, 0, opcode, 1, opcode_gas, None if block == BEFORE else opcode_state, cold,
                       words, words**2)])

    charged = f"max2({used}, {floor})"
    CHECKS.append((f"SELECT (intrinsic_gas, calldata_floor_gas, state_gas, "
                   f"max2(intrinsic_gas + gas_cumulative, calldata_floor_gas)) FROM {FRAME} "
                   f"WHERE transaction_hash = '{name}'",
                   f"({intrinsic}, {floor}, {sql(state)}, {charged})",
                   f"{name}: wrong intrinsic gas, floor, state gas or total"))
    CHECKS.append((f"SELECT ({', '.join('gas_' + resource for resource in RESOURCES)}) FROM {RESOURCE} "
                   f"WHERE transaction_hash = '{name}'", values(*resources), f"{name}: wrong resource split"))
    if sum(resources) != intrinsic + gas + 200 * code_size:
        raise ValueError(f"{name}: the expected split must add up to the gas before refunds and the floor")


CHECKS = []

# compute, memory, address access, state growth, history, bloom topics, block size
transaction(BEFORE, "old transfer", used=21000, intrinsic=21000, floor=21000, value=1,
            resources=(8500, 0, 300, 0, 6500, 0, 5700))
transaction(BEFORE, "old access list", used=32900, intrinsic=32900, floor=21000, addresses=1, keys=5,
            resources=(8500, 0, 12200, 0, 6500, 0, 5700))
transaction(BEFORE, "old creation", used=62428, intrinsic=53796, floor=22980, to=None, value=1, zero=6, nonzero=48,
            opcodes=(("CODECOPY", 15, 0, 0, 2), ("PUSH1", 17, 0, 0, 0)), code_size=43,
            resources=(9530, 6, 2800, 30400, 13443, 0, 6249))
transaction(BEFORE, "old calldata", used=25000, intrinsic=22600, floor=25000, nonzero=100,
            resources=(8500, 0, 300, 0, 7000, 0, 6800))

# 0x6f97b07e030a88a4764d5dc98b4f4f5818a5fb6d363ae455db792b1658305a14
transaction(AFTER, "self transfer", used=12000, intrinsic=12000, floor=12000, to=SENDER,
            resources=(4857, 0, 172, 0, 3714, 0, 3257))
# 0x5399fdc091b9979d4c5d4018c401ea7076a1c0feafb289fb49e538536a6ca375
transaction(AFTER, "transfer to a new account", used=204600, intrinsic=21000, floor=21000, value=17 * 10**16,
            outside=183600, outside_state=183600, resources=(4857, 0, 9172, 183600, 3714, 0, 3257))
# 0x1ea61f552f45e083be1bc6ba99793bb228ba46941fea6fbff1671714c7e52037
transaction(AFTER, "creation", used=274228, intrinsic=24796, floor=27456, to=None, value=1, zero=6, nonzero=48,
            outside=249402, outside_state=249390, opcodes=(("CODECOPY", 15, 0, 0, 2), ("PUSH1", 15, 0, 0, 0)),
            resources=(4857 + 4 + 12 + 24, 6, 12172, 249390, 3957, 0, 3806))
# 0x020947c695a5f1327541a3e20d00ada696fe9e75ae40f682cf4d72ad53400165
transaction(AFTER, "authorization and access list", used=275026, intrinsic=47236, floor=26520, addresses=1, keys=5,
            outside=227790, outside_state=218790, resources=(4857, 0, 44408, 218790, 3714, 0, 3257))
# 0xb8074511: ECRECOVER as the recipient
transaction(AFTER, "precompile", used=18064, intrinsic=15064, floor=15256, to=PRECOMPILE, nonzero=4, outside=3000,
            resources=(7857, 0, 3172, 0, 3734, 0, 3301))
# 0xbc514702ebcc4f77
transaction(AFTER, "calldata and access list", used=24920, intrinsic=24876, floor=24920, nonzero=103, addresses=1,
            keys=1, resources=(4857, 0, 11400, 0, 4229, 0, 4390))
# 0xe7617d8a5555d32413f4f1a21e5c3e245b7fe67af39fdf2ee7d1d50ee73bbd4c
transaction(AFTER, "selfdestruct to a new account", used=215603, intrinsic=15000, floor=15000,
            opcodes=(("SELFDESTRUCT", 200600, 183600, 1, 0), ("PUSH1", 3, 0, 0, 0)),
            resources=(9860, 0, 15172, 183600, 3714, 0, 3257))

# State gas in a call the transaction makes: the root's gas excludes it and its cumulative gas does not.
insert("canonical_execution_transaction", "block_number, transaction_hash, from_address, to_address, value, gas_used, "
       "n_input_bytes, n_input_zero_bytes, n_input_nonzero_bytes",
       [values(AFTER, name, SENDER, ACCOUNT, 0, used, 0, 0, 0) for name, used in
        (("slot created by a call", 128123), ("transfer without a trace", 15000))])
insert(AGG, "block_number, transaction_hash, call_frame_id, target_address, call_type, operation, opcode_count, gas, "
       "gas_cumulative, intrinsic_gas, state_gas, cold_access_count",
       [values(AFTER, "slot created by a call", *row) for row in (
           (0, ACCOUNT, "", "", 2, 3103, 113123, 15000, 0, 0), (0, ACCOUNT, "", "PUSH1", 1, 103, 103, None, 0, 0),
           (0, ACCOUNT, "", "CALL", 1, 3000, 113020, None, 0, 1),
           (1, CALLED, "CALL", "", 1, 110020, 110020, None, 97920, 0),
           (1, CALLED, "CALL", "SSTORE", 1, 110020, 110020, None, 97920, 1))])
# The row the model writes for a transaction without a trace: the receipt's gas is its intrinsic gas.
insert(FRAME, "block_number, transaction_hash, call_frame_id, opcode_count, gas, gas_cumulative, intrinsic_gas, state_gas",
       [values(AFTER, "transfer without a trace", 0, 0, 0, 0, 15000, None)])
for name, resources in (("slot created by a call", (4857 + 103 + 200, 0, 3172 + 2900 + 12000, 97920, 3714, 0, 3257)),
                        ("transfer without a trace", (8500, 0, 300, 0, 6500, 0, 5700))):
    CHECKS.append((f"SELECT ({', '.join('gas_' + resource for resource in RESOURCES)}) FROM {RESOURCE} "
                   f"WHERE transaction_hash = '{name}'", values(*resources), f"{name}: wrong resource split"))

# An authorization on a call that runs code: 9,000 to write the account and 35,190 for its delegation.
transaction(AFTER, "authorization and code", used=67109, intrinsic=22816, floor=15000, outside=44190,
            outside_state=35190, opcodes=(("PUSH1", 103, 0, 0, 0),),
            resources=(4960, 0, 19988, 35190, 3714, 0, 3257))


def opcode_rows(block, rows):
    """Check single-execution rows: opcode, gas, state gas, cold accesses, memory words, then the expected split."""
    for number, (opcode, gas, state, cold, words, *expected) in enumerate(rows):
        insert(AGG, "block_number, transaction_hash, call_frame_id, operation, opcode_count, gas, state_gas, "
               "cold_access_count, memory_words_sum_after, memory_words_sq_sum_after",
               [values(block, "opcodes", number, opcode, 1, gas, state, cold, words, words**2)])
        CHECKS.append((f"SELECT (gas_compute, gas_memory, gas_address_access, gas_state_growth) FROM {OPCODE_RESOURCE} "
                       f"WHERE block_number = {block} AND transaction_hash = 'opcodes' AND call_frame_id = {number}",
                       values(*expected), f"{opcode} of {gas} gas in block {block}: wrong resource split"))


# The split is compute, memory, address access, state growth.
opcode_rows(BEFORE, [
    ("SSTORE", 22100, None, 1, 0, 100, 0, 2100, 19900),
    ("SSTORE", 2900, None, 0, 0, 100, 0, 0, 2800),
    ("CALL", 2600, None, 1, 0, 100, 0, 2500, 0),
    ("BALANCE", 2600, None, 1, 0, 100, 0, 2500, 0),
    ("CREATE2", 32050, None, 0, 0, 1000, 0, 250, 24100),
])
opcode_rows(AFTER, [
    ("SSTORE", 110020, 97920, 1, 0, 100, 0, 12000, 97920),
    ("SSTORE", 10100, 0, 0, 0, 100, 0, 10000, 0),
    ("SSTORE", 100, 0, 0, 0, 100, 0, 0, 0),
    ("STATICCALL", 3018, 0, 1, 6, 100, 18, 2900, 0),
    ("DELEGATECALL", 100, 0, 0, 0, 100, 0, 0, 0),
    ("BALANCE", 3000, 0, 1, 0, 100, 0, 2900, 0),
    ("EXTCODESIZE", 3100, 0, 1, 0, 200, 0, 2900, 0),
    ("EXTCODESIZE", 200, 0, 0, 0, 200, 0, 0, 0),
    ("CREATE2", 331820, 319770, 0, 0, 50, 0, 12000, 319770),
])

run(FRAME)
run(OPCODE)
run(OPCODE_RESOURCE)
run(RESOURCE)
run(ACCESS_LIST)
run(CONTRACT)
run(BLOCK_CONTRACT)
for item in CHECKS:
    check(*item)

# One day holds both sides of the fork: 1 address and 5 keys before it, 2 addresses and 6 keys after.
check(f"SELECT (address_count, storage_key_count, eip2930_gas) FROM {ACCESS_LIST}",
      f"(3, 11, {2400 + 5 * 1900 + 2 * 2900 + 6 * 2000})", "The access list must cost what its fork charges")
check(f"SELECT arraySort(groupArray((toStringCutToZero(transaction_hash), target_address, gas))) FROM {CONTRACT} "
      f"WHERE block_number = {AFTER}",
      f"[('authorization and code', '{ACCOUNT}', 103), ('creation', '{ACCOUNT}', 249432), "
      f"('selfdestruct to a new account', '{ACCOUNT}', 200603), ('slot created by a call', '{ACCOUNT}', 3103), "
      f"('slot created by a call', '{CALLED}', 110020)]", "Only the code that contracts ran is their gas")
check(f"SELECT arraySort(groupArray((target_address, gas))) FROM {BLOCK_CONTRACT} WHERE block_number = {AFTER}",
      f"[('{ACCOUNT}', {103 + 249432 + 200603 + 3103}), ('{CALLED}', 110020)]", "The contracts of a block must add up")
print("SELECT 'glamsterdam gas fixtures passed';")
