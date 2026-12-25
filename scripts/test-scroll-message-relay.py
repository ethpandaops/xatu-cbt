"""Run int_scroll_message_relay over mainnet relays from Scroll.

Run from the repository root with
python3 scripts/test-scroll-message-relay.py | clickhouse local --multiquery
"""

import re
from pathlib import Path

NAME = "int_scroll_message_relay"
MESSENGER = "0x6774bcbd5cecef1336b5300fb5186a12ddd8b367"
RELAYED = "0x4641df4a962071e12719d8c8c8e5ac7fc4d97b927346a3d7a335b1f7517e133c"


def word(value):
    return f"{int(str(value), 16) if isinstance(value, str) else value:064x}"


def relay_input(sender, target, value, nonce, message=""):
    size = len(message) // 2
    padded = message.ljust(-(-size // 32) * 64, "0")
    proof = 0xE0 + len(padded) // 2
    return "0xc311b6fc" + "".join(map(word, (sender, target, value, nonce, 0xC0, proof, size))) + padded + word(0x40)


sql = Path(f"models/transformations/{NAME}.sql").read_text().split("---\n", 2)[2]
sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r"\1", sql)
sql = sql.replace("`{{ .self.database }}`.`{{ .self.table }}`", NAME)
sql = sql.replace("{{ .env.NETWORK }}", "mainnet").replace("{{ .task.start }}", "1800000000")
sql = sql.replace("{{ .bounds.start }}", "26650000").replace("{{ .bounds.end }}", "26710000")

migration = Path("migrations/266_l2_check_mantle_scroll.up.sql").read_text()
ddl = migration.split(f"CREATE TABLE {NAME}_local ON CLUSTER '{{cluster}}' (")[1]
print(f"CREATE TABLE {NAME} ({ddl.split(') ENGINE')[0]}) ENGINE=ReplacingMergeTree(updated_date_time)"
      f" ORDER BY {ddl.split('ORDER BY ')[1].splitlines()[0]};")
print("""
CREATE TABLE canonical_execution_logs (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    log_index UInt32, address String, topic0 String, topic1 Nullable(String), meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, log_index);
CREATE TABLE canonical_execution_traces (
    block_number UInt64, transaction_hash FixedString(66), internal_index UInt32, action_from String,
    action_to Nullable(String), action_call_type String, action_input Nullable(String),
    meta_network_name LowCardinality(String)
) ENGINE=MergeTree ORDER BY (meta_network_name, block_number, transaction_hash, internal_index);
CREATE TABLE canonical_execution_block (
    block_number UInt64, block_date_time DateTime64(3), meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number);
""")

# The first three transactions are real, with their proofs cut off: two plain withdrawals, relayed by the recipient and
# through another contract, and one through the ETH gateway, whose message carries calldata. The fourth relays two
# withdrawals at once, reusing the real arguments, after a call that made no event. In the last, no call matches.
PLAIN = ("8187b1f9b3af1ecf255c11deece7bd042f247e11", "8187b1f9b3af1ecf255c11deece7bd042f247e11", 9200000000000000, 0x2C88B)
PLAIN_HASH = "0x21d18b999fe52a16f7e0c43de1b800f8ab01d9ee89ff3265890ba5dfbd129291"
OTHER = ("533072a3fa0cb3149c791ca358203f55bd5cce42", "533072a3fa0cb3149c791ca358203f55bd5cce42", 4679678858904787, 0x4F4E5)
THROUGH = ("de549289e0f198556a084eae0cfd3eca3e43decf", "de549289e0f198556a084eae0cfd3eca3e43decf", 10**16, 0x2C67F)
THROUGH_HASH = "0x40d4cff79cfa3251fba9e5720b2718f6e7ae829eaf8f02d992938674350db627"
RECIPIENT = "8228c22c21e4622000ea1bfc6d1060039aa4266b"
GATEWAY = ("6ea73e05adc79974b931123675ea8f78ffdacdf0", "7f2b8c31f88b6006c382775eea88297ec1e3e905", 10**15, 0x51BC,
           "8eaac8a3" + word(RECIPIENT) * 2 + word(10**15) + word(0x80) + word(0))
GATEWAY_HASH = "0xd7f4dad5f5eeac1b3177ca358beaff29d30c8ad7ef8587fc40e8df6b91585aba"
BATCH = "0x" + "aa" * 32
UNMATCHED = "0x" + "bb" * 32
transactions = [
    (26703727, "2026-12-25 00:11:59", "0xa9be99f4315ac184ae2eec5176e792cda92a3daa9fdb7d17a3592667a197fb0f",
     "0x" + PLAIN[0], [PLAIN], [PLAIN_HASH]),
    (26656695, "2026-12-18 10:39:59", "0xc200c89432036b7a41e159cd73b1e776a706f36ff2a819aab5fbfb9a18958fbe",
     "0xe080d947d714b87723f83dadb8227f7b9f803192", [THROUGH], [THROUGH_HASH]),
    (26692766, "2026-12-23 11:22:59", "0x8115f070f1bd7ef391a7ac46b5a7226c2744913268594ab1e29c70401b537159",
     "0x" + RECIPIENT, [GATEWAY], [GATEWAY_HASH]),
    (26700000, "2026-12-24 11:44:11", BATCH, "0x" + "cc" * 20, [OTHER, THROUGH, PLAIN], [THROUGH_HASH, PLAIN_HASH]),
    (26700001, "2026-12-24 11:44:23", UNMATCHED, "0x" + "cc" * 20, [OTHER], ["0x" + "dd" * 32]),
]
for block, at, tx, caller, calls, hashes in transactions:
    print(f"INSERT INTO canonical_execution_block VALUES ({block}, '{at}', 'mainnet');")
    for i, call in enumerate(calls):
        data = relay_input(*call)
        # The proxy's delegate call repeats the arguments, and must not be taken for the call itself.
        print(f"INSERT INTO canonical_execution_traces VALUES"
              f" ({block}, '{tx}', {2 * i + 1}, '{caller}', '{MESSENGER}', 'call', '{data}', 'mainnet'),"
              f" ({block}, '{tx}', {2 * i + 2}, '{MESSENGER}', '0x79b6eabffaa958fdf2aa2bf632878bd323dcbf69',"
              f" 'delegate_call', '{data}', 'mainnet');")
    for i, message_hash in enumerate(hashes):
        print(f"INSERT INTO canonical_execution_logs VALUES"
              f" ({block}, 5, '{tx}', {i}, {i}, '{MESSENGER}', '{RELAYED}', '{message_hash}', 'mainnet'),"
              f" ({block}, 5, '{tx}', {i + 10}, {i + 10}, '0x{'11' * 20}', '{RELAYED}', '{message_hash}', 'mainnet');")

print(sql.rstrip() + ";")


def expect(condition, message):
    print(f"SELECT throwIf(NOT ({condition}), '{message}') FROM {NAME} FORMAT Null;")


expect("count() = 6", "Not one row per event of the messenger")
expect(f"countIf(message_hash = '{PLAIN_HASH}' AND message_sender = '0x{PLAIN[0]}' AND message_target = '0x{PLAIN[1]}'"
       " AND message_value = 9200000000000000 AND message_data_size = 0"
       f" AND caller = '0x{PLAIN[0]}' AND block_date_time = toDateTime('2026-12-25 00:11:59')) = 1",
       "A plain withdrawal was decoded wrongly")
expect(f"countIf(message_hash = '{THROUGH_HASH}' AND message_value = 10000000000000000"
       " AND caller = '0xe080d947d714b87723f83dadb8227f7b9f803192') = 1",
       "A relay through another contract was decoded wrongly")
expect(f"countIf(message_hash = '{GATEWAY_HASH}' AND message_target = '0x{GATEWAY[1]}'"
       " AND message_value = 1000000000000000 AND message_data_size = 164) = 1",
       "A gateway withdrawal was decoded wrongly")
expect(f"groupArrayIf(message_value, transaction_hash = '{BATCH}') IN"
       " ([toUInt256(10000000000000000), 9200000000000000], [toUInt256(9200000000000000), 10000000000000000])"
       f" AND countIf(transaction_hash = '{BATCH}' AND message_hash = '{PLAIN_HASH}' AND message_value = 9200000000000000) = 1",
       "Two relays in one transaction were matched to the wrong calls")
expect(f"countIf(transaction_hash = '{UNMATCHED}' AND message_value IS NULL AND caller IS NULL) = 1",
       "A relay with no matching call was lost or given another call")
