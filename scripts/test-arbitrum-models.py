"""Run the Arbitrum bridge models over real mainnet rows kept in tests/mainnet/fixtures/arbitrum.

Run from the repository root with
python3 scripts/test-arbitrum-models.py | clickhouse local --multiquery

Every expected value below is read from the raw log, trace and block rows in
the fixtures, not from the models.
"""

import re
from pathlib import Path

FIXTURES = Path("tests/mainnet/fixtures/arbitrum")


def render(name, start=0, end=0, task=1, network="mainnet"):
    header, sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[1:]
    declared = set(re.findall(r'"\{\{\w+\}\}\.(\w+)"', header))
    missing = set(re.findall(r'{{ index .dep "{{\w+}}" "(\w+)"', sql)) - declared
    if missing:
        raise ValueError(f"{name} reads undeclared inputs {sorted(missing)}")
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', sql)
    sql = re.sub(r"\{\{ if \.clickhouse\.cluster \}\}.*?\{\{ end \}\}", "", sql, flags=re.S)
    sql = sql.replace('`{{ .self.database }}`.`{{ .self.table }}`', name)
    sql = sql.replace('{{ .env.NETWORK }}', network).replace('{{ .task.start }}', str(task))
    sql = sql.replace('{{ .bounds.start }}', str(start)).replace('{{ .bounds.end }}', str(end))
    if "{{" in sql:
        raise ValueError(f"{name} has unrendered template: {sql[sql.index('{{'):][:80]}")
    # Production tables are Distributed and refuse plain IN and JOIN over them.
    plain = re.findall(r"(?<!GLOBAL )(?<!ASOF )\b(IN \(SELECT|INNER JOIN|LEFT JOIN|ASOF LEFT JOIN)", sql)
    if plain:
        raise ValueError(f"{name} uses {plain[0]} without GLOBAL")
    # CBT splits a transformation on every ';' and runs the pieces in order.
    if name.startswith(("int_arbitrum", "fct_arbitrum")) and ";" in sql.rstrip().rstrip(";"):
        raise ValueError(f"{name} contains ';' inside its statement")
    return sql.rstrip().rstrip(";")


def model(name, start=0, end=0, task=1):
    print(render(name, start, end, task) + ";")


def target(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER"
    migration = next(t for t in (p.read_text() for p in sorted(Path("migrations").glob("*.up.sql"))) if marker in t)
    ddl = migration.split(f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' (")[1]
    columns = ddl.split(") ENGINE")[0]
    key = ddl.split("ORDER BY ")[1].splitlines()[0]
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};")


def source(name, columns, key):
    print(f"CREATE TABLE {name} (updated_date_time DateTime DEFAULT now(), {columns}, "
          f"meta_network_name LowCardinality(String)) ENGINE=ReplacingMergeTree(updated_date_time) "
          f"ORDER BY ({key}) SETTINGS allow_nullable_key=1;")
    structure = ", ".join(c.strip() for c in columns.split(","))
    names = ", ".join(c.split()[0] for c in columns.split(","))
    data = (FIXTURES / f"{name}.tsv").read_text()
    print(f"INSERT INTO {name} ({names}, meta_network_name) SELECT *, 'mainnet' "
          f"FROM format(TSVWithNames, '{structure}', $fixture${data}$fixture$);")


def check(message, sql):
    print(f"SELECT throwIf(NOT ({sql}), '{message}');")


def u256(value):
    return f"toUInt256('{value}')"


print("SET session_timezone = 'UTC';")
source("canonical_execution_logs", """block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66),
    log_index UInt32, address String, topic0 String, topic1 Nullable(String), topic2 Nullable(String),
    topic3 Nullable(String), data Nullable(String)""", "block_number, transaction_hash, log_index")
source("canonical_execution_block", "block_number UInt64, block_date_time DateTime", "block_number")
source("canonical_execution_traces", """block_number UInt64, transaction_hash FixedString(66), internal_index UInt32,
    action_to Nullable(String), action_input Nullable(String), error Nullable(String)""",
       "block_number, transaction_hash, internal_index")

for name in ("dim_bridge_contract", "int_arbitrum_delayed_message", "int_arbitrum_sequencer_batch",
             "int_arbitrum_rollup_event", "fct_arbitrum_assertion", "fct_arbitrum_message",
             "fct_arbitrum_withdrawal"):
    target(name)

# The registry lists mainnet contracts only, so on other networks the models run and write nothing.
for name in ("int_arbitrum_delayed_message", "int_arbitrum_sequencer_batch", "int_arbitrum_rollup_event", "fct_arbitrum_withdrawal"):
    print(render(name, 21000000, 26646000, network="hoodi") + ";")
    print(f"SELECT throwIf(count() != 0, '{name} wrote rows on another network') FROM {name};")
# Before the registry's first run on mainnet, the models that read it must fail the interval, not record it empty.
print("SELECT throwIf(count() != 0, 'expected an empty registry') FROM dim_bridge_contract;")
for name in ("int_arbitrum_delayed_message", "int_arbitrum_sequencer_batch", "int_arbitrum_rollup_event", "fct_arbitrum_withdrawal"):
    # clickhouse-local reports a missing expected error without failing, so the script's caller checks its output.
    print(render(name, 21000000, 26646000) + "; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }")
    print(f"SELECT throwIf(count() != 0, '{name} wrote rows with an empty registry') FROM {name};")
model("dim_bridge_contract")

# Delayed messages 2652237 to 2652243, queued in blocks 26643727 to 26643743.
model("int_arbitrum_delayed_message", 26643700, 26643735, task=10)
model("int_arbitrum_delayed_message", 26643736, 26643799, task=10)
messages = "(SELECT * FROM int_arbitrum_delayed_message FINAL WHERE chain = 'arbitrum_one')"
check("Expected the 7 Arbitrum One messages with their kinds",
      f"(SELECT count() = 7 AND groupArraySorted(10)(message_index) = range(2652237, 2652244)"
      f" AND countIf(kind_name = 'eth_deposit') = 3 AND countIf(kind_name = 'batch_posting_report') = 3"
      f" AND countIf(kind_name = 'submit_retryable') = 1 FROM {messages})")
check("Every logged message should hash to the hash the bridge committed to",
      f"(SELECT countIf(data_hash_matches) = 7 FROM {messages})")
check("Wrong retryable or gateway deposit decode for message 2652237", f"""(SELECT count() = 1 FROM {messages}
    WHERE message_index = 2652237 AND inbox = '0x4dbd4fc535ac27206064b68ffcf827b0a60bab3f'
      AND sender = '0xb4b8b6f88361f48403514059f1f16c8e78d61ffd'
      AND l1_sender = '0xa3a7b6f88361f48403514059f1f16c8e78d60eec'
      AND data_length = {0x404} AND eth_value = {0xb7a3a8388c0 + 0x1eada * 0x736fc20}
      AND l2_to = '0x09e9222e96e7b4ae2a407b98d48e330053351eee' AND l2_call_value = 0
      AND max_submission_cost = {0xb7a3a8388c0} AND gas_limit = {0x1eada} AND max_fee_per_gas = {0x736fc20}
      AND excess_fee_refund_address = '0x758abd9e5b4bce3fd2537de1f4434829ac4abf63'
      AND gateway = '0xa3a7b6f88361f48403514059f1f16c8e78d60eec'
      AND token_address = '0x2260fac5e5542a773aa44fbcfedf7c193bc2c599' AND token_amount = {0x986c64}
      AND token_from = '0x6479bd9e5b4bce3fd2537de1f4434829ac4aae52'
      AND token_to = '0x6479bd9e5b4bce3fd2537de1f4434829ac4aae52')""")
check("A batch posting report keeps the raw SequencerInbox sender and carries no value", f"""(SELECT count() = 1 FROM {messages}
    WHERE message_index = 2652238 AND inbox = '0x1c479675ad559dc151f6ec7ed3fbf8cee79582b6'
      AND l1_sender = '0xc1b634853cb333d3ad8663715b08f41a3aec47cc' AND data_length = {0x9c}
      AND eth_value = 0 AND gateway IS NULL AND l2_to IS NULL)""")
check("Wrong ETH deposit decode or unaliasing", f"""(SELECT count() = 3 FROM {messages}
    WHERE (message_index, l1_sender, l2_to, eth_value) IN (
        (2652240, '0xd903633b56dbdbdb446b157dd3c69503656c730b', '0xd903633b56dbdbdb446b157dd3c69503656c730b', {u256(0x3569ae796d1d9b590)}),
        (2652241, '0xda1f7670957cecb65fbcdf12cc8afcd4707de64e', '0xda1f7670957cecb65fbcdf12cc8afcd4707de64e', {u256(0x126e0182252a94d29)}),
        (2652242, '0xd9e810a73680c45279a6fefbae38759ba9b8b78f', '0xd9e810a73680c45279a6fefbae38759ba9b8b78f', {u256(0x3569ae796d1d9b590)}))
      AND block_date_time = toDateTime({0x6b22ac2b}) AND block_number = 26643742)""")
check("Robinhood Chain messages decode on their own bridge with their own gateway", f"""(SELECT count() = 1
    FROM int_arbitrum_delayed_message FINAL WHERE chain = 'robinhood_chain' AND message_index = {0x7cb3b}
      AND bridge = '0xdf8755334ce7a73ccf6b581c02ea649ae3e864b3' AND kind_name = 'submit_retryable' AND data_hash_matches
      AND l1_sender = '0x85001cc4867c5e1c22da4b79bb8852b9e2a06da0' AND gateway = '0x85001cc4867c5e1c22da4b79bb8852b9e2a06da0'
      AND token_address = '0x5e7f6e008c6d9d7ad4c7eb75bd4ce62864cc7454' AND token_amount = {u256(0x1ae761b28b0362d3bf)}
      AND token_from = '0xff212d09cc2b5df6ff6ce72e99b81d102b9217be' AND token_to = '0x08bb17cf80ed16483efa0217480c94c233dd9900')""")
check("Only registered bridges produce rows", """(SELECT countIf(bridge NOT IN (SELECT address FROM dim_bridge_contract FINAL WHERE role = 'bridge')) = 0
    FROM int_arbitrum_delayed_message FINAL)""")
check("Registered inboxes and gateways are marked", f"""(SELECT countIf(inbox_registered) = 7
    AND countIf(gateway_registered) = 1 AND countIf(gateway_registered IS NULL) = 6 FROM {messages})""")

check("Expected one token and three ETH deposits, and no deposit from a batch report", f"""(SELECT
    countIf(deposit_type = 'token') = 1 AND countIf(deposit_type = 'token' AND message_index = 2652237) = 1
    AND countIf(deposit_type = 'eth') = 3 AND sumIf(eth_value, deposit_type = 'eth') = {u256(0x3569ae796d1d9b590 * 2 + 0x126e0182252a94d29)}
    AND countIf(deposit_type = 'none') = 3 AND countIf(deposit_type = 'none' AND kind_name != 'batch_posting_report') = 0
    FROM {messages})""")

# Batches up to block 26643799 first, as forward fill sees them, then the rest.
model("int_arbitrum_sequencer_batch", 26643600, 26643799, task=10)
check("Batches keep their own chain", """(SELECT countIf(chain = 'arbitrum_one') = 5 AND countIf(chain = 'robinhood_chain') = 1
    FROM int_arbitrum_sequencer_batch FINAL)""")
check("Wrong batch decode", f"""(SELECT count() = 1 FROM int_arbitrum_sequencer_batch FINAL
    WHERE chain = 'arbitrum_one' AND batch_sequence_number = {0x15523b} AND block_number = 26643775
      AND after_delayed_messages_read = {0x28784f} AND min_timestamp = {0x6b215c37} AND max_timestamp = {0x6b22b0b7}
      AND min_block_number = {0x196711f} AND max_block_number = {0x1968d7f} AND data_location = 'blob'
      AND block_date_time = toDateTime('2026-12-16 15:26:47', 'UTC'))""")
model("fct_arbitrum_message", 26643700, 26643799, task=20)
inclusion = "(SELECT * FROM fct_arbitrum_message FINAL WHERE chain = 'arbitrum_one')"
check("Messages 2652237 and 2652238 are first read by batch 0x15523b, the first of the batches reading up to 2652239",
      f"""(SELECT countIf(message_index IN (2652237, 2652238) AND included_batch_sequence_number = {0x15523b}
            AND included_block_number = 26643775 AND NOT force_included) = 2 FROM {inclusion})""")
check("Messages not read by any batch so far have no inclusion yet",
      f"(SELECT countIf(message_index >= 2652239 AND included_batch_sequence_number IS NULL) = 5 FROM {inclusion})")
model("int_arbitrum_sequencer_batch", 26643800, 26643900, task=30)
model("fct_arbitrum_message", 26643800, 26643900, task=30)
check("A later batch completes the messages it reads, whose own blocks were processed earlier",
      f"""(SELECT count() = 7 AND countIf(message_index >= 2652239 AND included_batch_sequence_number = {0x155240}
            AND included_block_number = 26643804) = 5 FROM {inclusion})""")
check("Wrong inclusion delay", f"""(SELECT count() = 1 FROM {inclusion} WHERE message_index = 2652240
    AND inclusion_delay_seconds = toUnixTimestamp(toDateTime('2026-12-16 15:32:35', 'UTC')) - {0x6b22ac2b})""")

# Withdrawals: two through one gateway in one transaction, a token, an ETH and a Classic outbox withdrawal.
model("fct_arbitrum_withdrawal", 26590000, 26646000, task=10)
withdrawals = "(SELECT * FROM fct_arbitrum_withdrawal FINAL WHERE chain = 'arbitrum_one')"
check("Expected five Arbitrum One withdrawals and none from a bridge of another chain",
      f"(SELECT count() = 5 FROM {withdrawals}) AND (SELECT count() = 0 FROM fct_arbitrum_withdrawal FINAL WHERE bridge = '0x7983403dda368aa7d67145a9b81c5c517f364c42')")
check("Two withdrawals in one transaction must each pair with their own execution and finalization", f"""(SELECT count() = 2 FROM {withdrawals}
    WHERE transaction_hash = '0xefd94d3955c4cd9545b982388cb59c525790f4c965f75f91c614308151f32c72'
      AND withdrawal_type = 'token' AND token_address = '0xdd69db25f6d620a7bad3023c5d32761d353d3de9'
      AND from_address = '0xe99a262bcbcdd6d6d1b8916da7d2201326bfa402' AND to_address = '0xe99a262bcbcdd6d6d1b8916da7d2201326bfa402'
      AND l2_sender = '0x09e9222e96e7b4ae2a407b98d48e330053351eee' AND outbox_registered AND outbox_entry_index = 0
      AND (log_index, outbox_log_index, outbox_transaction_index, amount, exit_num, l2_block_number, l2_date_time) IN (
          (370, 367, {0x1a798}, {u256(0xde0b6b3a7640000)}, {u256(0x4463)}, {0xadb34f2}, toDateTime({0x65d28571})),
          (374, 371, {0x1a799}, {u256(0x53444835ec580000)}, {u256(0x4464)}, {0xadb3591}, toDateTime({0x65d28598}))))""")
check("Wrong Classic outbox withdrawal", f"""(SELECT count() = 1 FROM {withdrawals}
    WHERE outbox = '0x760723cd2e632826c38fef8cd438a4cc7e7e1a40' AND outbox_registered AND withdrawal_type = 'eth'
      AND amount = {0x11c37937e08000} AND eth_value = {0x11c37937e08000} AND token_address IS NULL
      AND from_address = '0x69dcfbcbbcea2a61e97abbf79b0ccf6d3d73150c' AND to_address = '0x69dcfbcbbcea2a61e97abbf79b0ccf6d3d73150c'
      AND outbox_entry_index = {0x1fa} AND outbox_transaction_index = {0x34}
      AND l2_block_number = {0x60cab} AND l2_date_time = toDateTime({0x613c858e}))""")
check("Wrong ETH withdrawal", f"""(SELECT count() = 1 FROM {withdrawals}
    WHERE transaction_hash = '0xe78a4656b32d1f739084cdd45679caf8ec3bac0ba0576ab6a31242d1c8d16d8f'
      AND withdrawal_type = 'eth' AND amount = {0x2fbd55c62b58000} AND gateway IS NULL AND outbox_registered
      AND from_address = '0x4fd425792776ed571b4de4036c9aa592a8102a6b' AND outbox_transaction_index = {0x29230}
      AND l2_block_number = {0x1f9839eb} AND block_date_time = toDateTime('2026-12-16 16:23:23', 'UTC'))""")
check("Wrong token withdrawal", f"""(SELECT count() = 1 FROM {withdrawals}
    WHERE transaction_hash = '0x971f77a3453d8b2292cff87f15b06d3a6c47151a324a4387afe5f506fe1c7993'
      AND withdrawal_type = 'token' AND token_address = '0xbe042e9d09cb588331ff911c2b46fd833a3e5bd6'
      AND amount = {u256(0x2217d3d6497102a00000)} AND exit_num = {0xb931} AND to_address = '0xaf0da9190b3d635f662271ecb3eedee50da85b6d'
      AND outbox_transaction_index = {0x29305} AND l2_date_time = toDateTime({0x6b18bf45}))""")
check("Each spent message appears once", f"""(SELECT count() = uniqExact(outbox, outbox_entry_index, outbox_transaction_index)
    FROM {withdrawals})""")

# A node confirmed before BoLD, one left open when BoLD replaced its rollup, a confirmed and a pending BoLD assertion.
model("int_arbitrum_rollup_event", 21780000, 22000000, task=10)
model("int_arbitrum_rollup_event", 26590000, 26646000, task=10)
check("Expected the eight rollup and outbox events", """(SELECT count() = 8
    AND countIf(event_name = 'node_created') = 2 AND countIf(event_name = 'node_confirmed') = 1
    AND countIf(event_name = 'assertion_created') = 2 AND countIf(event_name = 'assertion_confirmed') = 1
    AND countIf(event_name = 'send_root_updated') = 2 FROM int_arbitrum_rollup_event FINAL)""")
model("fct_arbitrum_assertion", task=40)
assertions = "(SELECT * FROM fct_arbitrum_assertion FINAL WHERE chain = 'arbitrum_one')"
check("Wrong node confirmed before BoLD", f"""(SELECT count() = 1 FROM {assertions}
    WHERE assertion_hash = '0x1116374d76de7bd2e62a3c3f9a3069984c81cc063318633802552baec2184087' AND node_num = {0x4fc9}
      AND rollup = '0x5ef0d09d1e6204141b4d37530808ed19f60fba35'
      AND parent_assertion_hash = '0xcadb9f6316d56140b2b7cb0d25f3e1533f0f66167bd4b671b2935e3ba0ad04c2'
      AND l2_block_hash = '0x2c2ec061556cf614f472ea66ee86c2eef5061621a2a95621f9959b39fde8f3d9'
      AND send_root = '0xca77a6bb82bf8a376ff2ee34425b2949a25ff152b529603f68811b06a01c72d8'
      AND inbox_batch = {0xc6150} AND machine_status = 1 AND status = 'confirmed' AND confirmed_block_number = 21829771
      AND confirmation_matches_claim AND outbox_root_set AND sibling_count = 0)""")
check("A node still open when BoLD replaced its rollup is superseded", f"""(SELECT count() = 1 FROM {assertions}
    WHERE assertion_hash = '0xbef6eadf26b83512ef18ae2293059cdb222c60c74339b0bbe71c63b6ba39ef24' AND node_num = {0x5060}
      AND status = 'superseded' AND confirmed_block_number IS NULL AND confirmation_matches_claim IS NULL)""")
check("Wrong confirmed BoLD assertion", f"""(SELECT count() = 1 FROM {assertions}
    WHERE assertion_hash = '0xbb142cf6471f8b402d0fe6b369a4adb326aff89fe74ae4cf16f8cef91c1812b6' AND node_num IS NULL
      AND rollup = '0x4dceb440657f21083db8add07665f8ddbe1dcfc0'
      AND l2_block_hash = '0xde7234bacf5d25d42afa63c494ecec8c49b1996e0ff8ab258070dde60bbfbac0'
      AND send_root = '0xdd061e7c6f49cb19079d1ca101c7c50b1afc6f6cdebaa77b052e4f8eebc401da'
      AND inbox_batch = {0x1544c9} AND required_stake = {u256(0xc328093e61ee400000)} AND confirm_period_blocks = {0xb2fa}
      AND status = 'confirmed' AND confirmed_block_number = 26645943 AND confirmation_matches_claim AND outbox_root_set)""")
check("Wrong pending BoLD assertion", f"""(SELECT count() = 1 FROM {assertions}
    WHERE assertion_hash = '0xf1d6ae55ab133c29b8078eb6e7d1c5821e591ea496a6c97e852a41dde6b1a987'
      AND parent_assertion_hash = '0x541298d9370b7fd4d2f3b6c57369ee9259b346ce9ba2a8ba08f39f042754319e'
      AND inbox_batch = {0x1552f2} AND status = 'pending' AND block_date_time = toDateTime('2026-12-16 21:49:47', 'UTC'))""")

# Constructed cases, shaped like the real events: what a sender, a withdrawal
# recipient or a rival asserter controls must not change how value is counted.
BRIDGE = "0x8315177ab297ba92a06054ce80a67ed4dbd7ed3a"
INBOX = "0x4dbd4fc535ac27206064b68ffcf827b0a60bab3f"
OUTBOX = "0x0b9857ae2d4a3dbe74ffe1d7df045bb7f96e4840"
ROLLUP = "0x4dceb440657f21083db8add07665f8ddbe1dcfc0"
X = "0x000000000000000000000000000000000000beef"
X_ALIAS = "0x111100000000000000000000000000000000d000"
Y = "0x00000000000000000000000000000000000000aa"
WBTC = "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599"
SA = "0x00000000000000000000000000000000000005a0"
SB = "0x00000000000000000000000000000000000005b0"
T_MD = "0x5e3c1311ea442664e8b1611bfabef659120ea7a0a2cfc0667700bebc69cbffe1"
T_IMD = "0xff64905f73a67fb594e0f940a8075a860db489ad991e032f48c81123eb52d60b"
T_DI = "0xb8910b9960c443aac3240b98585384e3a6f109fbf6969e264c3f183d69aba7e1"
T_BCT = "0x2d9d115ef3e4a606d698913b1eae831a3cdfe20d9a83d48007b0526749c3d466"
T_OTE = "0x20af7f3bbfe38132b8900ae295cd9c8d1914be7052d061a511f3f728dab18964"
T_WF = "0x891afe029c75c4f8c5855fc3480598bc5a53739344f6ae575bdb7ea2a79f56b3"
T_AC = "0x901c3aee23cf4478825462caaab375c606ab83516060388344f0650340753630"
T_ACONF = "0xfc42829b29c259a7370ab56c8f69fce23b5f351a9ce151da453281993ec0090c"
ETH = 10 ** 18
B = 26000000


def word(value):
    return value[2:].rjust(64, "0") if isinstance(value, str) else format(value, "064x")


def topic(value):
    return "0x" + word(value)


def tx(n):
    return "0x" + format(n, "064x")


rows = []


def log(block, txh, index, address, t0, t1=None, t2=None, t3=None, data="0x", data_sql=None):
    def q(v):
        return "NULL" if v is None else f"'{v}'"
    rows.append(f"({block}, 1, '{txh}', {index}, '{address}', '{t0}', {q(t1)}, {q(t2)}, {q(t3)}, {data_sql or q(data)})")


def retryable_message(block, txh, index, message_index, sender, to, call_value, deposit, submission_cost):
    payload = "".join(word(v) for v in (to, call_value, deposit, submission_cost, X, X, 0, 0, 0))
    head, tail = "0x" + word(INBOX) + word(9) + word(sender), word(1) + word(1700000000)
    log(block, txh, index, BRIDGE, T_MD, topic(message_index), topic(0xacc),
        data_sql=f"concat('{head}', lower(hex(keccak256(unhex('{payload}')))), '{tail}')")
    log(block, txh, index + 1, INBOX, T_IMD, topic(message_index), data="0x" + word(0x20) + word(len(payload) // 2) + payload)


def assertion(block_hash, send_root):
    words = [word(0)] * 25
    words[13], words[14], words[15], words[17] = word(block_hash), word(send_root), word(10), word(1)
    return "0x" + "".join(words)


# 100 ETH sent with a retryable by a contract that also logs a DepositInitiated for an arbitrary token.
retryable_message(B, tx(1), 1, 5000000, X_ALIAS, Y, 100 * ETH, 100 * ETH + 10 ** 15, 10 ** 15)
log(B, tx(1), 3, X, T_DI, topic(X), topic(Y), topic(5000000), data="0x" + word(WBTC) + word(10 ** 30))
# 1000 ETH with no call value, all of which reaches L2, and a call value the deposit does not cover.
retryable_message(B, tx(2), 1, 5000001, X_ALIAS, Y, 0, 1000 * ETH, 10 ** 15)
retryable_message(B, tx(3), 1, 5000002, X_ALIAS, Y, 10 ** 24, 10 ** 15, 10 ** 15)
# 100 ETH withdrawn to a contract that logs a WithdrawalFinalized for an arbitrary token.
log(B + 1, tx(4), 10, OUTBOX, T_OTE, topic(X), topic(SA), topic(0), data="0x" + word(777))
log(B + 1, tx(4), 11, X, T_WF, topic(X), topic(X), topic(1), data="0x" + word(WBTC) + word(10 ** 30))
log(B + 1, tx(4), 12, BRIDGE, T_BCT, topic(OUTBOX), topic(X), data="0x" + word(100 * ETH) + word(0x40) + word(0))
# Withdrawal 1001 (50 ETH) runs withdrawal 1002 (1 ETH) to the same target inside its call.
log(B + 2, tx(5), 20, OUTBOX, T_OTE, topic(X), topic(SA), topic(0), data="0x" + word(1001))
log(B + 2, tx(5), 21, OUTBOX, T_OTE, topic(X), topic(SB), topic(0), data="0x" + word(1002))
log(B + 2, tx(5), 22, BRIDGE, T_BCT, topic(OUTBOX), topic(X), data="0x" + word(1 * ETH) + word(0x40) + word(0))
log(B + 2, tx(5), 23, BRIDGE, T_BCT, topic(OUTBOX), topic(X), data="0x" + word(50 * ETH) + word(0x40) + word(0))
# Rival BoLD assertions on one parent, then the first is confirmed.
log(B + 3, tx(6), 30, ROLLUP, T_AC, topic(0xa1), topic(0x9999), data=assertion(0xb1, 0x51))
log(B + 3, tx(7), 31, ROLLUP, T_AC, topic(0xa2), topic(0x9999), data=assertion(0xb2, 0x52))
log(B + 4, tx(8), 32, ROLLUP, T_ACONF, topic(0xa1), data="0x" + word(0xb1) + word(0x51))
print("INSERT INTO canonical_execution_logs (block_number, transaction_index, transaction_hash, log_index, address, topic0,"
      " topic1, topic2, topic3, data, meta_network_name) SELECT *, 'mainnet' FROM values('block_number UInt64,"
      " transaction_index UInt64, transaction_hash FixedString(66), log_index UInt32, address String, topic0 String,"
      " topic1 Nullable(String), topic2 Nullable(String), topic3 Nullable(String), data Nullable(String)', "
      + ", ".join(rows) + ");")
print(f"INSERT INTO canonical_execution_block (block_number, block_date_time, meta_network_name)"
      f" SELECT number, toDateTime(1700000000 + number - {B}), 'mainnet' FROM numbers({B}, 10);")
for name in ("int_arbitrum_delayed_message", "fct_arbitrum_withdrawal", "int_arbitrum_rollup_event"):
    model(name, B, B + 9, task=50)
model("fct_arbitrum_assertion", task=60)
constructed = f"(SELECT * FROM int_arbitrum_delayed_message FINAL WHERE block_number BETWEEN {B} AND {B + 9})"
check("A DepositInitiated from an unregistered contract must not hide the ETH its message carried", f"""(SELECT count() = 1
    FROM {constructed} WHERE message_index = 5000000 AND deposit_type = 'retryable'
      AND eth_value = {u256(100 * ETH + 10 ** 15)} AND gateway = '{X}' AND NOT gateway_registered
      AND token_address = '{WBTC}' AND token_amount = {u256(10 ** 30)})""")
check("A retryable deposit counts the ETH sent, not the call value it names", f"""(SELECT countIf(message_index = 5000001
    AND deposit_type = 'retryable' AND eth_value = {u256(1000 * ETH)}) = 1
    AND countIf(message_index = 5000002 AND deposit_type = 'retryable' AND eth_value = {10 ** 15}) = 1 FROM {constructed})""")
withdrawn = f"(SELECT * FROM fct_arbitrum_withdrawal FINAL WHERE block_number BETWEEN {B} AND {B + 9})"
check("A WithdrawalFinalized from an unregistered call target must not turn ETH into a token withdrawal", f"""(SELECT count() = 1
    FROM {withdrawn} WHERE transaction_hash = '{tx(4)}' AND withdrawal_type = 'eth' AND amount = {u256(100 * ETH)}
      AND token_address IS NULL AND gateway = '{X}' AND NOT gateway_registered
      AND gateway_token_address = '{WBTC}' AND gateway_token_amount = {u256(10 ** 30)})""")
check("A withdrawal run inside another pairs with its own execution", f"""(SELECT count() = 2 FROM {withdrawn}
    WHERE transaction_hash = '{tx(5)}' AND (log_index, outbox_log_index, outbox_transaction_index, l2_sender, eth_value) IN (
        (22, 21, 1002, '{SB}', {u256(ETH)}), (23, 20, 1001, '{SA}', {u256(50 * ETH)})))""")
check("A BoLD rival is rejected once the other side of its parent is confirmed", f"""(SELECT countIf(assertion_hash = '{topic(0xa1)}'
    AND status = 'confirmed' AND sibling_count = 1) = 1 AND countIf(assertion_hash = '{topic(0xa2)}' AND status = 'rejected'
    AND rejected_block_number = {B + 4} AND sibling_count = 1) = 1 FROM fct_arbitrum_assertion FINAL)""")
print("SELECT 'arbitrum models ok';")
