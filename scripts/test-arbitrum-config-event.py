"""Run int_arbitrum_config_event over mainnet logs from Arbitrum One and Robinhood Chain.

Run from the repository root with
python3 scripts/test-arbitrum-config-event.py | clickhouse local --multiquery
"""

import re
from pathlib import Path


def render(name):
    header, sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[1:]
    declared = set(re.findall(r'"\{\{\w+\}\}\.(\w+)"', header))
    missing = set(re.findall(r'{{ index .dep "{{\w+}}" "(\w+)"', sql)) - declared
    if missing:
        raise ValueError(f"{name} reads undeclared inputs {sorted(missing)}")
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', sql)
    sql = sql.replace('`{{ .self.database }}`.`{{ .self.table }}`', name)
    sql = sql.replace('{{ .env.NETWORK }}', 'mainnet').replace('{{ .task.start }}', '1800000000')
    sql = sql.replace('{{ .bounds.start }}', '15000000').replace('{{ .bounds.end }}', '25500000')
    return sql.rstrip() + ';'


def target(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    migration = next(t for t in (p.read_text() for p in Path("migrations").glob("*.up.sql")) if marker in t)
    ddl = migration.split(marker)[1]
    columns = ddl.split(') ENGINE')[0]
    key = ddl.split('ORDER BY ')[1].splitlines()[0]
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};")


ROBINHOOD_INIT = "0x7982d3d9da29185af78f7802cd2bdb04bdfb702766bb583c3b2804d762dc1fa8"
WORD = "0" * 64


def word(value):
    return f"{value:064x}"


def address_topic(address):
    return f"'0x{address[2:]:0>64}'"


target("dim_bridge_contract")
target("int_arbitrum_config_event")
print("""
CREATE TABLE canonical_execution_logs (
    block_number UInt64, transaction_index UInt64, transaction_hash FixedString(66), internal_index UInt32,
    log_index UInt32, address String, topic0 String, topic1 Nullable(String), topic2 Nullable(String),
    topic3 Nullable(String), data Nullable(String), meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number, transaction_hash, log_index);
CREATE TABLE canonical_execution_block (
    block_number UInt64, block_date_time DateTime, meta_network_name LowCardinality(String)
) ENGINE=ReplacingMergeTree ORDER BY (meta_network_name, block_number);
""")

# On mainnet the guard must hold back an interval while the registry is still empty.
# Other networks have no registry rows, so there it must let every interval run.
guard, insert = render("int_arbitrum_config_event").split(";", 1)
condition = guard.split("SELECT throwIf(", 1)[1].rsplit(",", 1)[0]
print(f"SELECT throwIf(NOT ({condition}), 'The guard let an interval run before the registry loaded');")
print(guard.replace("'mainnet' = 'mainnet'", "'hoodi' = 'mainnet'") + ";")
# The registry's later statements clear superseded rows, which a fresh table has none of.
print(render("dim_bridge_contract").split(";")[0] + ";")

# Real mainnet logs, except at block 25000000: a two-validator ValidatorsSet, a forced
# refund of two stakers, a forced assertion, a delayed inbox change and an
# InboxToggle from an unregistered contract. Upgrades, admin, ownership and role
# events belong to the bridge contract change models, so they must not appear.
validators_set = (
    "0x" + word(0x40) + word(0xa0) + word(2) + "0" * 24 + "aa" * 20 + "0" * 24 + "bb" * 20
    + word(2) + word(0) + word(1)
)
stakers_refunded = "0x" + word(0x20) + word(2) + "0" * 24 + "cc" * 20 + "0" * 24 + "dd" * 20
logs = [
    # Robinhood Chain's deployment transaction.
    (24994238, 276, ROBINHOOD_INIT, 669, "0xdf8755334ce7a73ccf6b581c02ea649ae3e864b3",
     "0xbc7cd75a20ee27fd9adebab32041f755214dbc6bffa90cc0225b39da2e5c2d3b",
     address_topic("0xc678f7b95a7d1f77c6024c0086301d21402854b1"), "NULL", "NULL", "NULL"),
    (24994238, 276, ROBINHOOD_INIT, 691, "0x1232813bdd40aa9d53066a880de78a4be70b90fd",
     "0x8be0079c531659141344cd1fd0a4f28419497f9722a3daafe3b4186f6b6457e0",
     address_topic("0xe06bc77336e201c4c08751918a4bb99ddf0e1bf7"),
     address_topic("0x552603b4bc1f5e896af2854548d6380f45f1b4bf"), "NULL", "NULL"),
    (24994238, 276, ROBINHOOD_INIT, 694, "0xdf8755334ce7a73ccf6b581c02ea649ae3e864b3",
     "0x6675ce8882cb71637de5903a193d218cc0544be9c0650cb83e0955f6aa2bf521",
     address_topic("0x1a07cc4bd17e0118bdb54d70990d2158abad7a2d"), "NULL", "NULL", f"'0x{word(1)}'"),
    (24994238, 276, ROBINHOOD_INIT, 698, "0xdf8755334ce7a73ccf6b581c02ea649ae3e864b3",
     "0x5e3c1311ea442664e8b1611bfabef659120ea7a0a2cfc0667700bebc69cbffe1", f"'0x{WORD}'", f"'0x{WORD}'", "NULL",
     "'0x000000000000000000000000c34f4907822d1cdc6ae3038be22e6f12dea35bd4000000000000000000000000000000000000000000000000000000000000000b00000000000000000000000000000000000000000000000000000000000000002981de1e4f8b69286a41970412e466c8298decaca46a40ce66f4028e03a833ab000000000000000000000000000000000000000000000000000000001f6297520000000000000000000000000000000000000000000000000000000069f388af'"),
    (24994238, 276, ROBINHOOD_INIT, 703, "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0xfc1b83c11d99d08a938e0b82a0bd45f822f71ff5abf23f999c93c4533d752464", "NULL", "NULL", "NULL",
     "'0xc2c02df561d4afaf9a1d6785f70098ec3874765c638e3cb6dbe8d3c83333e14c0000000000000000000000000000000000000000000000000000000000001237'"),
    (24994238, 276, ROBINHOOD_INIT, 706, "0xbd0d173eeb87d57a09521c24388a12789f33ba96",
     "0x28bcc5626d357efe966b4b0876aa1ee8ab99e26da4f131f6a2623f1800701c21", "NULL", "NULL", "NULL",
     "'0x000000000000000000000000daa526086787d9debe1d7f3ffdb1fe50cf8687f40000000000000000000000000000000000000000000000000000000000000001'"),
    (24994238, 276, ROBINHOOD_INIT, 708, "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0x0d9690f97165f35991ae60d2a97e04aff472c08729722a9236ff1bc8b9ba90c0", "NULL", "NULL", "NULL",
     "'0x000000000000000000000000000000000000000000000000000000000000004000000000000000000000000000000000000000000000000000000000000000800000000000000000000000000000000000000000000000000000000000000001000000000000000000000000a0a1d8cd6f867a583a39232a477ff231afd8ec4c00000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000001'"),
    (24994238, 276, ROBINHOOD_INIT, 709, "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0x7e644d79422f17c01e4894b5f4f588d331ebfa28653d42ae832dc59e38c9798f", "NULL", "NULL", "NULL",
     "'0x000000000000000000000000e06bc77336e201c4c08751918a4bb99ddf0e1bf7000000000000000000000000552603b4bc1f5e896af2854548d6380f45f1b4bf'"),
    (24994241, 266, "0x81bff1ecff665d7a0dded1ee2871d5ec010dbf43ff70d0bde5a3adba81302618", 590,
     "0x6a2e3a1e16fc29f27ce61429746d558d656975bb",
     "0x812ca95fe4492a9e2d1f2723c2c40c03a60a27b059581ae20ac4e4d73bfba354",
     address_topic("0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"),
     address_topic("0xf7e12b9614b509c747ab4423bc4acf923759cf1b"), "NULL", "NULL"),
    (24995620, 80, "0x27646796618ea9d58a93a8c5ac384dc10c822e3cb96498b310310dbd81206aba", 227,
     "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0xd957cf2340073335d256f72a9ef89cf1a43c31143341a6a53575ef33e987beb8",
     address_topic("0xa0a1d8cd6f867a583a39232a477ff231afd8ec4c"),
     address_topic("0xa0a1d8cd6f867a583a39232a477ff231afd8ec4c"), "NULL", f"'0x{WORD}{word(10**18)}'"),
    (25000000, 1, "0x" + "ee" * 32, 1, "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0x0d9690f97165f35991ae60d2a97e04aff472c08729722a9236ff1bc8b9ba90c0", "NULL", "NULL", "NULL",
     f"'{validators_set}'"),
    (25000000, 1, "0x" + "ee" * 32, 3, "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0x53e7f63f13f0c1bf266cf49783f9c98757c2adbe729a1358bc92635b2b4d7352", "NULL", "NULL", "NULL",
     f"'{stakers_refunded}'"),
    (25000000, 1, "0x" + "ee" * 32, 4, "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0x0ef6ac64bd6b0fa95ed37aa19a1b16613fb89e2269c92639a9d516a64fea4938", "'0x" + "12" * 32 + "'", "NULL", "NULL",
     "NULL"),
    (25000000, 1, "0x" + "ee" * 32, 5, "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0xce7e7eac3fe4e3d77ad155523b4ddb4446965e38cbc7c8a484bb82dc817637ef", "NULL", "NULL", "NULL",
     f"'0x{'0' * 24}{'ab' * 20}{word(0)}'"),
    (25000000, 2, "0x" + "ef" * 32, 2, "0x1111111111111111111111111111111111111111",
     "0x6675ce8882cb71637de5903a193d218cc0544be9c0650cb83e0955f6aa2bf521",
     address_topic("0x" + "22" * 20), "NULL", "NULL", f"'0x{word(1)}'"),
    (25303532, 93, "0x26bd9c1aa908b6d600c8eb2ecaa1613d86ce94b438f8aa393ce89c3d12951c6a", 201,
     "0x552603b4bc1f5e896af2854548d6380f45f1b4bf",
     "0xf6391f5c32d9c69d2a47ea670b442974b53935d1edc7fd64eb21e047a839171b",
     "'0xd8aa0f3194971a2a116679f7c2090f6939c8d4e01a2a8d7e41d55e5351469e63'",
     address_topic("0xc8451c5de260e7ea1b879e7994967077e71230ca"),
     address_topic("0x552603b4bc1f5e896af2854548d6380f45f1b4bf"), "NULL"),
    (25303532, 93, "0x26bd9c1aa908b6d600c8eb2ecaa1613d86ce94b438f8aa393ce89c3d12951c6a", 203,
     "0x1a07cc4bd17e0118bdb54d70990d2158abad7a2d",
     "0xd9739f45a01ce092c5cdb3d68f63d63d21676b1c6c0b4f9cbc6be4cf5449595a",
     address_topic("0xf70da97812cb96acdf810712aa562db8dfa3dbef"), "NULL", "NULL", f"'0x{word(1)}'"),
    (25333169, 117, "0x34dc9cba53b01b332a497fc39d68af07bcb637643b35902cced1cf927ff48d4e", 234,
     "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0x0d9690f97165f35991ae60d2a97e04aff472c08729722a9236ff1bc8b9ba90c0", "NULL", "NULL", "NULL",
     "'0x000000000000000000000000000000000000000000000000000000000000004000000000000000000000000000000000000000000000000000000000000000800000000000000000000000000000000000000000000000000000000000000001000000000000000000000000992d8d50548fcccaf11147a9a692c496011c8aa000000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000001'"),
    (25333169, 117, "0x34dc9cba53b01b332a497fc39d68af07bcb637643b35902cced1cf927ff48d4e", 236,
     "0x23a19d23e89166adedbdcb432518ab01e4272d94",
     "0x7c4db9e8738aa15b72d17ae77a824047a59f8657e14b5a5a75cb6d08213a1db7", "NULL", "NULL", "NULL",
     "'0xc10cd7ec6acaf1c441a3f6bd0900ad20f15855ba775a96f1939118cbc629dc97'"),
    (25333169, 117, "0x34dc9cba53b01b332a497fc39d68af07bcb637643b35902cced1cf927ff48d4e", 237,
     "0x552603b4bc1f5e896af2854548d6380f45f1b4bf",
     "0x4d7dbdcc249630ec373f584267f10abf44938de920c32562f5aee93959c25258",
     address_topic("0x23a19d23e89166adedbdcb432518ab01e4272d94"), "NULL", "NULL",
     "'0x00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000000000002489384960c10cd7ec6acaf1c441a3f6bd0900ad20f15855ba775a96f1939118cbc629dc9700000000000000000000000000000000000000000000000000000000'"),
    (25439557, 306, "0x99708f7a4a0d28f77a03e3f15fc1b8c48c39f9d81a7d6ab5ca6f5e725488a17f", 1018,
     "0x1a07cc4bd17e0118bdb54d70990d2158abad7a2d",
     "0x16435b45f7482047f839a6a19d291442627200f52cad2803c595150d0d440eb3", "NULL", "NULL", "NULL", f"'0x{WORD}'"),
    # Arbitrum One: the pre-BoLD stake event, and BoLD's whitelist switch.
    (15447731, 131, "0x146f1fa436cb293b46c874a2a2e1aab33ae6836ba0c676d68eb197f7c5f867c5", 296,
     "0x5ef0d09d1e6204141b4d37530808ed19f60fba35",
     "0xebd093d389ab57f3566918d2c379a2b4d9539e8eb95efad9d5e465457833fde6",
     address_topic("0x83215480db2c6a7e56f9e99ef93ab9b36f8a3dd5"), "NULL", "NULL", f"'0x{WORD}{word(10**18)}'"),
    (21830860, 20, "0xe9788a104f8443b5900e54f8c887f0522d121487fc343a1ff90e1e6ed987967e", 116,
     "0x4dceb440657f21083db8add07665f8ddbe1dcfc0",
     "0x016436ae56a1958a8efa3965e4839a8a90009e0a225fd19fe89b701c99f3e6e9", "NULL", "NULL", "NULL", f"'0x{word(1)}'"),
]
rows = ",\n    ".join(
    f"({b}, {ti}, '{tx}', 0, {li}, '{a}', '{t0}', {t1}, {t2}, {t3}, {d}, 'mainnet')"
    for b, ti, tx, li, a, t0, t1, t2, t3, d in logs
)
print(f"INSERT INTO canonical_execution_logs VALUES\n    {rows};")
blocks = {15447731: "2022-08-31 16:44:05", 21830860: "2025-02-12 14:00:11", 24994238: "2026-04-30 16:51:59",
          24994241: "2026-04-30 16:52:35", 24995620: "2026-04-30 21:30:23", 25000000: "2026-05-01 10:00:00",
          25303532: "2026-06-12 19:39:35", 25333169: "2026-06-16 22:46:23", 25439557: "2026-07-01 18:48:59"}
print("INSERT INTO canonical_execution_block VALUES " + ", ".join(
    f"({b}, '{t}', 'mainnet')" for b, t in blocks.items()) + ";")

print(guard + ";" + insert)


def expect(condition, message):
    print(f"SELECT throwIf(NOT ({condition}), '{message}') FROM int_arbitrum_config_event FINAL;")


expect("count() = 19", "Expected one row per config event and per listed address, and nothing from other logs")
expect("countIf(contract = '0x1111111111111111111111111111111111111111') = 0",
       "A contract missing from the registry leaked in")
expect("countIf(chain = 'arbitrum_one') = 2 AND countIf(chain = 'robinhood_chain') = 17",
       "Rows took the wrong chain from the registry")
expect("countIf(block_number = 25000000 AND event_name = 'validators_set' AND item_index = 0"
       " AND subject_address = '0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' AND enabled = false) = 1"
       " AND countIf(block_number = 25000000 AND event_name = 'validators_set' AND item_index = 1"
       " AND subject_address = '0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' AND enabled = true) = 1",
       "ValidatorsSet did not pair each validator with its own flag")
expect("countIf(event_name = 'validators_set' AND enabled AND subject_address IN"
       " ('0xa0a1d8cd6f867a583a39232a477ff231afd8ec4c', '0x992d8d50548fcccaf11147a9a692c496011c8aa0')) = 2",
       "Robinhood Chain validators were not decoded")
expect("countIf(event_name = 'user_stake_updated' AND chain = 'robinhood_chain'"
       " AND subject_address = '0xa0a1d8cd6f867a583a39232a477ff231afd8ec4c'"
       " AND related_address = '0xa0a1d8cd6f867a583a39232a477ff231afd8ec4c' AND value = 1000000000000000000) = 1"
       " AND countIf(event_name = 'user_stake_updated' AND chain = 'arbitrum_one'"
       " AND subject_address = '0x83215480db2c6a7e56f9e99ef93ab9b36f8a3dd5' AND isNull(related_address)"
       " AND value = 1000000000000000000) = 1",
       "Stake updates before and after BoLD were decoded wrongly")
expect("countIf(event_name = 'validator_whitelist_disabled_set' AND enabled AND chain = 'arbitrum_one') = 1",
       "Arbitrum One whitelist switch missing")
expect("countIf(event_name = 'allow_list_enabled_updated' AND enabled = false) = 1"
       " AND countIf(event_name = 'allow_list_address_set' AND enabled"
       " AND subject_address = '0xf70da97812cb96acdf810712aa562db8dfa3dbef') = 1",
       "Inbox allowlist events were decoded wrongly")
expect("countIf(event_name = 'inbox_toggle' AND enabled"
       " AND subject_address = '0x1a07cc4bd17e0118bdb54d70990d2158abad7a2d') = 1"
       " AND countIf(event_name = 'batch_poster_set' AND enabled"
       " AND subject_address = '0xdaa526086787d9debe1d7f3ffdb1fe50cf8687f4') = 1",
       "Bridge or sequencer inbox permissions were decoded wrongly")
expect("countIf(event_name = 'rollup_initialized' AND value = 4663"
       " AND value_bytes32 = '0xc2c02df561d4afaf9a1d6785f70098ec3874765c638e3cb6dbe8d3c83333e14c') = 1"
       " AND countIf(event_name = 'wasm_module_root_set'"
       " AND value_bytes32 = '0xc10cd7ec6acaf1c441a3f6bd0900ad20f15855ba775a96f1939118cbc629dc97') = 1",
       "Rollup chain id or wasm module root was decoded wrongly")
expect("countIf(event_name = 'gateway_set' AND subject_address = '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2'"
       " AND related_address = '0xf7e12b9614b509c747ab4423bc4acf923759cf1b') = 1",
       "Gateway registration was decoded wrongly")
expect("countIf(event_name = 'target_call_executed' AND value = 0"
       " AND subject_address = '0x23a19d23e89166adedbdcb432518ab01e4272d94') = 1",
       "UpgradeExecutor call was decoded wrongly")
expect("countIf(event_name = 'stakers_force_refunded' AND item_index = 0"
       " AND subject_address = '0xcccccccccccccccccccccccccccccccccccccccc') = 1"
       " AND countIf(event_name = 'stakers_force_refunded' AND item_index = 1"
       " AND subject_address = '0xdddddddddddddddddddddddddddddddddddddddd' AND isNull(enabled)) = 1"
       " AND countIf(event_name = 'assertion_force_confirmed' AND value_bytes32 = '0x" + "12" * 32 + "') = 1"
       " AND countIf(event_name = 'delayed_inbox_set' AND enabled = false"
       " AND subject_address = '0xabababababababababababababababababababab') = 1",
       "Forced rollup actions were decoded wrongly")
expect("countIf(topic0 IN ('0xbc7cd75a20ee27fd9adebab32041f755214dbc6bffa90cc0225b39da2e5c2d3b',"
       " '0x7e644d79422f17c01e4894b5f4f588d331ebfa28653d42ae832dc59e38c9798f',"
       " '0x8be0079c531659141344cd1fd0a4f28419497f9722a3daafe3b4186f6b6457e0',"
       " '0xf6391f5c32d9c69d2a47ea670b442974b53935d1edc7fd64eb21e047a839171b')) = 0",
       "Upgrade, admin, ownership or role events leaked in")
expect("countIf(block_number = 25439557 AND block_date_time = toDateTime('2026-07-01 18:48:59')) = 1",
       "Block time was not joined")
