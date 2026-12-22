"""Run the staking protocol models on mainnet log fixtures and synthetic protocol events, and check the results.

Run from the repository root with
python3 scripts/test-staking-protocol-models.py | clickhouse local --multiquery

The decoders read real mainnet logs, and their expected values come from parsing the same hex in Python.
The generic tables read synthetic rows of the protocol tables they combine, chosen so that a wrong join,
bound or day boundary gives a different answer, with expected values worked out by hand.
"""

import re
from datetime import datetime
from pathlib import Path

NETWORK = "mainnet"
ETH = 10**18
RETH = "0xae78736cd615f374d3085123a210448e74fc6393"
NODE = "0x393387063500ae94da411af46febf5c379b096d8"
ETH_TOKEN = "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
CURATED = "0x55032650b14df07b85bf18a3a3ec8e0af2e028d5"
OPERATOR_ADDED = "0xc52ec0ad7872dae440d886040390c13677df7bf3cca136d8d81e5e5e7dd62ff1"
OPERATOR_NAME_SET = "0xcb16868f4831cc58a28d413f658752a2958bd1f50e94ed6391716b936c48093b"

# block_number, transaction_hash, log_index, address, topic0, topic1, topic2, topic3, data
LOGS = [
    # rETH TokensBurned and TokensMinted.
    (26600104, "0x989661976a52075e264f45852a363d5456737d9594bcf3e1330f6d68359c5ca3", 592, RETH,
     "0x19783b34589160c168487dc7f9c51ae0bcefe67a47d6708fba90f6ce0366d3d1", "0x000000000000000000000000e56f811fb6c50180e512e4465fc1a6b18f4ee756", None, None,
     "0x00000000000000000000000000000000000000000000000000318aa72a9d059e000000000000000000000000000000000000000000000000003a5573b147cc17000000000000000000000000000000000000000000000000000000006b1aa94b"),
    (26600760, "0xccf1ac82ce66b0b3ecdaf2782955149708a900c94ce32eacbff96be5a512dd24", 119, RETH,
     "0x6155cfd0fd028b0ca77e8495a60cbe563e8bce8611f0aad6fedbdaafc05d44a2", "0x000000000000000000000000a90a4b3f1da2e9293d05c6b881c06f73279a07dc", None, None,
     "0x0000000000000000000000000000000000000000000000005e3ddd7861967eca0000000000000000000000000000000000000000000000006ef77fa2a8060000000000000000000000000000000000000000000000000000000000006b1ac80b"),
    # TokensMinted from another token, and the rETH event copied by another contract.
    (26543612, "0x038bb1dd7b131f2204b58a8784f0c07ec2da99e33935f306fd8c994f127f2da8", 495, "0x67a0e4fd41221ff0c121b921b029fb95c14ecd2c",
     "0x6155cfd0fd028b0ca77e8495a60cbe563e8bce8611f0aad6fedbdaafc05d44a2", "0x000000000000000000000000719870b7f16259c9c6c62a34856ab66a025a8ce8",
     "0x0000000000000000000000000000000000000000000000000000000000000192", None,
     "0x00000000000000000000000000000000000000000000002c3e967b18d550aaaa00000000000000000000000000000000000000000000002c3e967b18d550aaaa"),
    (26600760, "0x" + "12" * 32, 7, "0x67a0e4fd41221ff0c121b921b029fb95c14ecd2c",
     "0x6155cfd0fd028b0ca77e8495a60cbe563e8bce8611f0aad6fedbdaafc05d44a2", "0x000000000000000000000000a90a4b3f1da2e9293d05c6b881c06f73279a07dc", None, None,
     "0x0000000000000000000000000000000000000000000000005e3ddd7861967eca0000000000000000000000000000000000000000000000006ef77fa2a8060000000000000000000000000000000000000000000000000000000000006b1ac80b"),
    # BalancesUpdated before Houston, with the block in the data, and after, with the block in topic1.
    (19002312, "0x4a620d23c9a2b2a9ba0c2b3a5d814d3f5bb99f6ead16856126041af2ac703820", 308, "0x07fcabcbe4ff0d80c2b1eb42855c0131b6cba2f4",
     "0x7bbbb137fdad433d6168b1c75c714c72b8abe8d07460f0c0b433063e7bf1f394", None, None, None,
     "0x000000000000000000000000000000000000000000000000000000000121f3800000000000000000000000000000000000000000000082fe95e9ad18ffc82869000000000000000000000000000000000000000000007cef57d686f3dfe3f32100000000000000000000000000000000000000000000779759a97981dcac97d20000000000000000000000000000000000000000000000000000000065a34eb3"),
    (26605121, "0x6aa10b72c08a2e44ece61e3bc877f704e4c96daf8c87b0201a2eb3bd8d47e6e8", 61, "0x1d9f14c6bfd8358b589964bad8665add248e9473",
     "0xdd27295717c4fbd48b1840f846e18be6f0b7bd6b55608e697e53b15848cecdf9", "0x000000000000000000000000000000000000000000000000000000000195f5ea", None, None,
     "0x000000000000000000000000000000000000000000000000000000006b1b915f000000000000000000000000000000000000000000004ae5d3b76f3cdf7c8a90000000000000000000000000000000000000000000004aa39902a2d62b54fa11000000000000000000000000000000000000000000003f9aee82c2ab08a36e9d000000000000000000000000000000000000000000000000000000006b1b9573"),
    # The same event from the contract of another protocol.
    (26605121, "0x" + "13" * 32, 3, "0xda9726fd0b1ae8a4d7bc1cd2bb8ad1d0a39f1fa3",
     "0xdd27295717c4fbd48b1840f846e18be6f0b7bd6b55608e697e53b15848cecdf9", "0x000000000000000000000000000000000000000000000000000000000195f5ea", None, None,
     "0x000000000000000000000000000000000000000000000000000000006b1b915f000000000000000000000000000000000000000000004ae5d3b76f3cdf7c8a90000000000000000000000000000000000000000000004aa39902a2d62b54fa11000000000000000000000000000000000000000000003f9aee82c2ab08a36e9d000000000000000000000000000000000000000000000000000000006b1b9573"),
    # ether.fi nodes: StakeDeposit of both versions, EtherFiNodeCreated, ValidatorCreated and the pubkey link.
    (18294723, "0x5960f120ac57cd3cc546b5e4e436d14bdc7e450d325d8846063e1f85a9e61554", 462, "0x25e821b7197b146f7713c3b89b6a4d83516b912d",
     "0x86e0466dd60d91baa207b29754278f3565c959d5b0c619a80e7ecb7e4351f401", "0x00000000000000000000000000fb1f6032d08690ad087c731ce505ebb1a2c7bc", None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000eb000000000000000000000000123966144273aa803f940aee47a6d4d7e2c36e9b"),
    (22938433, "0xd986b09f16bf769debf89f29d009151e845a085afb1c6695ce674ad571c45c53", 470, "0x25e821b7197b146f7713c3b89b6a4d83516b912d",
     "0x71055523e548abbe2e8f8cf6ae548d26ec4e36ea7d62caecfe259670393e27a7", "0x000000000000000000000000977c26ce24036fa66ee2bfaead9556bc2b8a9aea",
     "0x000000000000000000000000000000000000000000000000000000000001b4fa", "0x0000000000000000000000001035b78ac7e1ba55bbbd41c97574665708a6ef8f",
     "0x0000000000000000000000000000000000000000000000000000000000000001"),
    (26234959, "0x5d9a38ef0d469255ccddc348ffd4cb506c1ca3a1d605f57117b40acfbd9cbf07", 1125, "0x25e821b7197b146f7713c3b89b6a4d83516b912d",
     "0x1a61f990373064e9c18b5f83af4cc59b932ffec1f8034b0aa496c7d896ec8888", "0x000000000000000000000000" + NODE[2:], None, None, None),
    (26564276, "0x6617dd43c7e5eedc55561515dc350d6c0a0e7ee469fdb807693b6d49873f273c", 614, "0x25e821b7197b146f7713c3b89b6a4d83516b912d",
     "0x145257af791e94a9baa6d143d80bb91506202de6e8b49814e221785063248a1b", "0xc4d5139a703b9e14ee0edf31a8b4c22b647cc8312b1ac6598d05df28b80d3b14",
     "0x000000000000000000000000" + NODE[2:], None,
     "0x0000000000000000000000000000000000000000000000000000000000000020000000000000000000000000000000000000000000000000000000000000003088c8a04c46682a0cdd1dcda99d842d5c10cd7eac23497bc412400d440a00d3b027f85d2689bd7b51ea52aaf2bc54347100000000000000000000000000000000"),
    (26564276, "0x6617dd43c7e5eedc55561515dc350d6c0a0e7ee469fdb807693b6d49873f273c", 612, "0x8b71140ad2e5d1e7018d2a7f8a288bd3cd38916f",
     "0x5e525a525cf73653f769c8305dc71a68b85b0e62e3cc5258fe187ff9fd3e5cb9", "0xc4d5139a703b9e14ee0edf31a8b4c22b647cc8312b1ac6598d05df28b80d3b14",
     "0x000000000000000000000000" + NODE[2:], "0x000000000000000000000000000000000000000000000000000000000001d591",
     "0x0000000000000000000000000000000000000000000000000000000000000020000000000000000000000000000000000000000000000000000000000000003088c8a04c46682a0cdd1dcda99d842d5c10cd7eac23497bc412400d440a00d3b027f85d2689bd7b51ea52aaf2bc54347100000000000000000000000000000000"),
    # Liquified: stETH deposited through the ether.fi Liquifier, and the same event from another contract.
    (26647038, "0x590dfc40b2c5bde021ce75b14c3166e9165e775f30fb30897649c459878f3462", 36, "0x9ffdf407cde9a93c47611799da23924af3ef764f",
     "0x2c19962a366d611900b92f328f12302cf959ee57063a989a1869fc342220ed50", None, None, None,
     "0x000000000000000000000000cfc6d9bd7411962bfe7145451a7ef71a24b6a7a200000000000000000000000000000000000000000000000115a73c7d47d8bdbb000000000000000000000000ae7ab96520de3a18e5e111b5eaab095312d7fe840000000000000000000000000000000000000000000000000000000000000000"),
    (26647038, "0x" + "17" * 32, 37, "0x" + "18" * 20,
     "0x2c19962a366d611900b92f328f12302cf959ee57063a989a1869fc342220ed50", None, None, None,
     "0x000000000000000000000000cfc6d9bd7411962bfe7145451a7ef71a24b6a7a200000000000000000000000000000000000000000000000115a73c7d47d8bdbb000000000000000000000000ae7ab96520de3a18e5e111b5eaab095312d7fe840000000000000000000000000000000000000000000000000000000000000000"),
    # EtherFiNodeCreated copied by another contract.
    (26234959, "0x" + "14" * 32, 2, "0x8b71140ad2e5d1e7018d2a7f8a288bd3cd38916f",
     "0x1a61f990373064e9c18b5f83af4cc59b932ffec1f8034b0aa496c7d896ec8888", "0x000000000000000000000000" + "77" * 20, None, None, None),
    # Lido node operator names: three curated operators added, one renamed, and a simple DVT operator.
    (11483150, "0xa136a4128e3af3f063463b929d38bb148c9a21866fba1ead65b44461cbdb9b29", 245, CURATED, OPERATOR_ADDED, None, None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000080000000000000000000000000dd4bc51496dc93a0c47008e820e0d80745476f22000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000125374616b696e6720466163696c6974696573"),
    (18293362, "0xcd406d8439cf7b635ede687ea4fbe6d3e3a7d33e1a16c78ca5ba304ac06cb415", 218, CURATED, OPERATOR_ADDED, None, None, None,
     "0x000000000000000000000000000000000000000000000000000000000000002400000000000000000000000000000000000000000000000000000000000000800000000000000000000000000209a89b6d9f707c14eb6cd4c3fb519280a7e1ac000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000054e756d6963"),
    (18293362, "0xcd406d8439cf7b635ede687ea4fbe6d3e3a7d33e1a16c78ca5ba304ac06cb415", 226, CURATED, OPERATOR_ADDED, None, None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000260000000000000000000000000000000000000000000000000000000000000080000000000000000000000000ca6817dab36850d58375a10c78703ce49d41d25a0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000f526f636b617761795820496e667261"),
    (25402340, "0x64e170b59639c474afbed78b2a863e849721e394017a39fae787a197465b6b1c", 190, CURATED, OPERATOR_NAME_SET,
     "0x0000000000000000000000000000000000000000000000000000000000000024", None, None,
     "0x000000000000000000000000000000000000000000000000000000000000002000000000000000000000000000000000000000000000000000000000000000054d4156414e"),
    (19520932, "0xe91a0faae2f7d83aaf8cca45b5afee314d96c0dd89694271a8985180ff3012be", 261, "0xae7b191a31f627b4eb1d4dac64eab9976995b433", OPERATOR_ADDED, None, None, None,
     "0x000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000800000000000000000000000001be56168350795b2e8bd47bab65c87372af066bc0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001c4c69646f2078204f626f6c3a20417a75726520416c626174726f7373"),
    # The same NodeOperatorAdded from another contract.
    (19520932, "0x" + "15" * 32, 9, "0x" + "16" * 20, OPERATOR_ADDED, None, None, None,
     "0x000000000000000000000000000000000000000000000000000000000000000500000000000000000000000000000000000000000000000000000000000000800000000000000000000000001be56168350795b2e8bd47bab65c87372af066bc0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000358595a"),
]

BLOCKS = {
    18294723: "2023-10-06 23:25:35", 19002312: "2024-01-14 03:02:11", 22938433: "2025-07-17 10:50:23",
    26234959: "2026-10-20 16:21:35", 26543612: "2026-12-02 16:24:35", 26564276: "2026-12-05 13:28:47",
    26600104: "2026-12-10 13:29:47", 26647038: "2026-12-17 02:21:59",
    11483150: "2020-12-19 10:34:44", 18293362: "2023-10-06 18:51:23", 19520932: "2024-03-26 20:20:11", 25402340: "2026-06-26 14:15:47", 26600760: "2026-12-10 15:40:59", 26605121: "2026-12-11 06:17:23",
}

# Synthetic rate updates: protocol table, share_rate, pooled ETH, shares, block, time, log_index.
# Lido reports carry the APR the oracle report states, which the rate table keeps.
LIDO_REPORTS = [
    (1.2, 1200 * ETH, 1000 * ETH, 26500000, "2026-12-01 12:00:00", 1, 0.031),
    (1.2001, 1200100 * ETH // 1000, 1000 * ETH, 26507000, "2026-12-02 12:00:00", 1, 0.032),
    (1.2008, 1200800 * ETH // 1000, 1000 * ETH, 26550000, "2026-12-09 12:00:00", 1, 0.033),
    (1.2015, 1201500 * ETH // 1000, 1000 * ETH, 26650000, "2026-12-17 12:00:00", 1, 0.034),
]
ETHERFI_RATES = [
    (1.05, 1050 * ETH, 1000 * ETH, 26520000, "2026-12-05 01:00:00", 1),
    (1.06, 1060 * ETH, 1000 * ETH, 26527000, "2026-12-05 23:00:00", 1),
    # A second update in the same block has no time to annualise over.
    (1.061, 1061 * ETH, 1000 * ETH, 26527000, "2026-12-05 23:00:00", 2),
]
CBETH_RATES = [
    (1.1, 26507001, "2026-12-02 23:59:59", 1),
    (1.11, 26507002, "2026-12-03 00:00:00", 1),
]

# Synthetic Lido withdrawal queue events: event, from, to, owner, stETH, shares, ETH, block, time, log_index.
LIDO_QUEUE = [
    ("requested", 9, 9, "0x" + "a1" * 20, 1 * ETH, ETH, 0, 26500100, "2026-12-01 10:00:00", 1),
    ("requested", 10, 10, "0x" + "a2" * 20, 2 * ETH, 2 * ETH, 0, 26500200, "2026-12-01 11:00:00", 1),
    ("requested", 11, 11, "0x" + "a3" * 20, 3 * ETH, 3 * ETH, 0, 26510000, "2026-12-03 09:00:00", 1),
    ("requested", 12, 12, "0x" + "a4" * 20, 4 * ETH, 4 * ETH, 0, 26520100, "2026-12-05 09:00:00", 1),
    ("finalized", 5, 9, "", 0, 0, 0, 26505000, "2026-12-02 00:00:00", 1),
    ("finalized", 10, 10, "", 0, 0, 0, 26515000, "2026-12-04 12:00:00", 1),
    ("finalized", 11, 11, "", 0, 0, 0, 26530000, "2026-12-06 08:00:00", 1),
    ("claimed", 9, 9, "0x" + "a1" * 20, 0, 0, 990 * ETH // 1000, 26511000, "2026-12-03 10:00:00", 1),
    ("claimed", 10, 10, "0x" + "a2" * 20, 0, 0, 2 * ETH, 26521000, "2026-12-05 10:00:00", 1),
]

# Synthetic ether.fi withdrawal events: event, path, request ID, account, eETH, shares, ETH, output token, time, log_index.
PQ = {k: "0x" + k * 32 for k in ["aa", "bb", "cc", "dd"]}
ETHERFI_EVENTS = [
    ("requested", "withdraw_request_nft", "9", "0x" + "b1" * 20, 5 * ETH, 5 * ETH, 0, "", "2026-12-01 08:00:00", 1),
    ("requested", "withdraw_request_nft", "11", "0x" + "b2" * 20, 6 * ETH, 6 * ETH, 0, "", "2026-12-01 09:00:00", 1),
    ("requested", "withdraw_request_nft", "12", "0x" + "b3" * 20, 7 * ETH, 7 * ETH, 0, "", "2026-12-01 10:00:00", 1),
    # The NFT queue finalizes every request up to an ID: 10 reaches 9, 11 reaches 11. As strings "9" > "11".
    ("finalized", "withdraw_request_nft", "10", "", 0, 0, 0, "", "2026-12-02 00:00:00", 1),
    ("finalized", "withdraw_request_nft", "11", "", 0, 0, 0, "", "2026-12-04 00:00:00", 1),
    ("invalidated", "withdraw_request_nft", "11", "", 0, 0, 0, "", "2026-12-03 01:00:00", 1),
    ("validated", "withdraw_request_nft", "11", "", 0, 0, 0, "", "2026-12-03 02:00:00", 1),
    ("invalidated", "withdraw_request_nft", "12", "", 0, 0, 0, "", "2026-12-03 01:00:00", 2),
    # A later bound reaches request 12, which was invalidated first, so it is never finalized.
    ("finalized", "withdraw_request_nft", "13", "", 0, 0, 0, "", "2026-12-06 00:00:00", 1),
    ("claimed", "withdraw_request_nft", "9", "0x" + "b1" * 20, 0, 0, 4950 * ETH // 1000, "", "2026-12-05 00:00:00", 1),
    # The priority queue finalizes each request on its own.
    ("requested", "priority_queue", PQ["aa"], "0x" + "c1" * 20, 1 * ETH, ETH, 0, "", "2026-12-02 01:00:00", 1),
    ("requested", "priority_queue", PQ["bb"], "0x" + "c2" * 20, 1 * ETH, ETH, 0, "", "2026-12-02 01:00:00", 2),
    ("requested", "priority_queue", PQ["cc"], "0x" + "c3" * 20, 1 * ETH, ETH, 0, "", "2026-12-02 01:00:00", 3),
    ("requested", "priority_queue", PQ["dd"], "0x" + "c4" * 20, 1 * ETH, ETH, 0, "", "2026-12-02 01:00:00", 4),
    ("finalized", "priority_queue", PQ["aa"], "", 0, 0, 0, "", "2026-12-03 01:00:00", 1),
    ("cancelled", "priority_queue", PQ["bb"], "", 0, 0, 0, "", "2026-12-02 05:00:00", 1),
    ("finalized", "priority_queue", PQ["cc"], "", 0, 0, 0, "", "2026-12-03 01:00:00", 2),
    ("claimed", "priority_queue", PQ["cc"], "0x" + "c3" * 20, 0, 0, ETH, "", "2026-12-04 01:00:00", 1),
    ("finalized", "priority_queue", PQ["dd"], "", 0, 0, 0, "", "2026-12-03 01:00:00", 3),
    # Seizing emits the request's claim event, but the ETH goes to the protocol.
    ("claimed", "priority_queue", PQ["dd"], "0x" + "c4" * 20, 0, 0, ETH, "", "2026-12-04 01:00:00", 3),
    ("seized", "priority_queue", PQ["dd"], "", 0, 0, 0, "", "2026-12-04 01:00:00", 4),
    # Instant payouts: a redemption in ETH counts as paid out, one in stETH does not.
    ("redeemed", "instant_redemption", "", "0x" + "d1" * 20, 3 * ETH, 3 * ETH, 2990 * ETH // 1000, ETH_TOKEN, "2026-12-02 03:00:00", 1),
    ("redeemed", "instant_redemption", "", "0x" + "d2" * 20, 3 * ETH, 3 * ETH, 2990 * ETH // 1000, "0xae7ab96520de3a18e5e111b5eaab095312d7fe84", "2026-12-02 03:00:00", 2),
    ("withdrawn", "liquidity_pool", "", "0x" + "d3" * 20, 0, 0, 4 * ETH, "", "2026-12-02 04:00:00", 1),
]

DEPOSITS = {
    "int_lido_deposit": [(32 * ETH, "2026-12-01 01:00:00", 1), (1 * ETH, "2026-12-05 01:00:00", 1)],
    "int_etherfi_deposit": [(5 * ETH, "2026-12-01 02:00:00", 1)],
}

POD_ETHERFI, POD_SOLO = "0x" + "e1" * 20, "0x" + "e2" * 20
MINIPOOL, MEGAPOOL, OPERATOR = "0x" + "f1" * 20, "0x" + "f2" * 20, "0x" + "f3" * 20


def abi_string(data, offset_word):
    offset = word(data, offset_word)
    length = int(data[2 + 2 * offset: 2 + 2 * offset + 64], 16)
    return bytes.fromhex(data[2 + 2 * offset + 64: 2 + 2 * offset + 64 + 2 * length]).decode()


def word(data, n):
    return int(data[2 + 64 * n: 2 + 64 * (n + 1)], 16)


def log(block, log_index):
    return next(row for row in LOGS if row[0] == block and row[2] == log_index)


def ts(text):
    return int(datetime.fromisoformat(text + "+00:00").timestamp())


def sql_str(value):
    return "NULL" if value is None else f"'{value}'"


def render(name, start=0, end=30000000, task=1800000000):
    header, sql = Path(f"models/transformations/{name}.sql").read_text().split("---\n", 2)[1:]
    declared = set(re.findall(r'"\{\{\w+\}\}\.(\w+)"', header))
    missing = set(re.findall(r'{{ index .dep "{{\w+}}" "(\w+)"', sql)) - declared
    if missing:
        raise ValueError(f"{name} reads undeclared inputs {sorted(missing)}")
    sql = sql.split("\n\nDELETE FROM")[0]
    sql = re.sub(r'{{ index .dep "{{\w+}}" "(\w+)" "helpers" "from" }}', r'\1', sql)
    sql = re.sub(
        r'{{ if eq \.env\.NETWORK "(\w+)" }}(.*?)(?:{{ else if eq \.env\.NETWORK "(\w+)" }}(.*?))?{{ else }}(.*?){{ end }}',
        lambda m: m[2] if m[1] == NETWORK else m[4] if m[3] == NETWORK else m[5],
        sql,
    )
    sql = sql.replace('`{{ .self.database }}`.`{{ .self.table }}`', name)
    sql = sql.replace('{{ .env.NETWORK }}', NETWORK).replace('{{ .task.start }}', str(task))
    sql = sql.replace('{{ .bounds.start }}', str(start)).replace('{{ .bounds.end }}', str(end))
    if "{{" in sql:
        raise ValueError(f"{name} has template syntax this script does not render")
    return sql.rstrip().rstrip(';')


def target(name):
    marker = f"CREATE TABLE {name}_local ON CLUSTER '{{cluster}}' ("
    migration = next(text for text in (p.read_text() for p in sorted(Path("migrations").glob("*.up.sql"))) if marker in text)
    ddl = migration.split(marker)[1]
    columns = ddl.split(') ENGINE')[0]
    key = ddl.split('ORDER BY ')[1].splitlines()[0]
    print(f"CREATE TABLE {name} ({columns}) ENGINE=ReplacingMergeTree(updated_date_time) ORDER BY {key};")


def check(sql, message):
    print(f"SELECT throwIf(NOT ifNull(({sql}), false), '{message}');")


def insert(table, columns, rows):
    print(f"INSERT INTO {table} ({columns}) VALUES " + ", ".join(rows) + ";")


DECODERS = ["int_rocketpool_reth_event", "int_rocketpool_network_balance", "int_etherfi_node", "int_lido_node_operator_event",
            "int_etherfi_liquifier_deposit"]
GENERIC = ["fct_staking_protocol_rate_update", "fct_staking_protocol_rate_daily", "fct_staking_protocol_withdrawal_request",
           "fct_staking_protocol_withdrawal_queue_daily", "fct_staking_protocol_flow_daily", "dim_staking_protocol_address",
           "dim_lido_node_operator"]
INPUTS = ["fct_lido_oracle_report", "int_etherfi_exchange_rate", "int_cbeth_exchange_rate", "int_lido_withdrawal_queue_event",
          "int_etherfi_withdrawal_event", "int_lido_deposit", "int_etherfi_deposit", "int_eigenlayer_pod",
          "int_rocketpool_minipool", "int_rocketpool_megapool"]


def main():
    print("""
CREATE TABLE canonical_execution_logs (block_number UInt64, transaction_hash FixedString(66), log_index UInt32,
    address String, topic0 String, topic1 Nullable(String), topic2 Nullable(String), topic3 Nullable(String),
    data Nullable(String), meta_network_name String) ENGINE=ReplacingMergeTree ORDER BY (block_number, log_index);
CREATE TABLE canonical_execution_block (block_number UInt64, block_date_time DateTime64(3), meta_network_name String)
    ENGINE=ReplacingMergeTree ORDER BY block_number;
""")
    for name in DECODERS + GENERIC + INPUTS:
        target(name)

    print("INSERT INTO canonical_execution_logs VALUES\n" + ",\n".join(
        f"({b}, '{tx}', {li}, '{addr}', '{t0}', {sql_str(t1)}, {sql_str(t2)}, {sql_str(t3)}, {sql_str(data)}, '{NETWORK}')"
        for b, tx, li, addr, t0, t1, t2, t3, data in LOGS) + ";")
    # Another network's copy of every log must not be read.
    print("INSERT INTO canonical_execution_logs SELECT block_number, transaction_hash, log_index + 1000, address, topic0, "
          "topic1, topic2, topic3, data, 'hoodi' FROM canonical_execution_logs;")
    print("INSERT INTO canonical_execution_block VALUES " + ", ".join(f"({b}, '{t}', '{NETWORK}')" for b, t in BLOCKS.items()) + ";")

    insert("fct_lido_oracle_report",
           "report_date_time, share_rate, apr, post_total_pooled_ether_wei, post_total_shares, event_block_number, event_date_time, transaction_hash, log_index",
           [f"('{t}', {r}, {a}, {p}, {s}, {b}, '{t}', '0x{'01' * 32}', {li})" for r, p, s, b, t, li, a in LIDO_REPORTS])
    insert("int_etherfi_exchange_rate", "share_rate, total_pooled_ether_wei, total_shares, event_block_number, event_date_time, transaction_hash, log_index",
           [f"({r}, {p}, {s}, {b}, '{t}', '0x{'02' * 32}', {li})" for r, p, s, b, t, li in ETHERFI_RATES])
    insert("int_cbeth_exchange_rate", "share_rate, event_block_number, event_date_time, transaction_hash, log_index",
           [f"({r}, {b}, '{t}', '0x{'03' * 32}', {li})" for r, b, t, li in CBETH_RATES])
    insert("int_lido_withdrawal_queue_event",
           "event_name, request_id_from, request_id_to, owner, steth_amount_wei, shares, eth_amount_wei, event_block_number, event_date_time, transaction_hash, log_index",
           [f"('{e}', {f}, {to}, '{o}', {a}, {s}, {w}, {b}, '{t}', '0x{'04' * 32}', {li})" for e, f, to, o, a, s, w, b, t, li in LIDO_QUEUE])
    insert("int_etherfi_withdrawal_event",
           "event_name, withdrawal_path, request_id, account, eeth_amount_wei, eeth_shares, eth_amount_wei, output_token, event_block_number, event_date_time, transaction_hash, log_index",
           [f"('{e}', '{p}', '{r}', '{a}', {x}, {s}, {w}, '{o}', {ts(t)}, '{t}', '0x{'05' * 32}', {li})"
            for e, p, r, a, x, s, w, o, t, li in ETHERFI_EVENTS])
    for table, rows in DEPOSITS.items():
        insert(table, "amount_wei, event_block_number, event_date_time, transaction_hash, log_index",
               [f"({a}, {ts(t)}, '{t}', '0x{'06' * 32}', {li})" for a, t, li in rows])
    insert("int_eigenlayer_pod", "pod_address, pod_owner, event_block_number, event_date_time, transaction_hash, log_index",
           [f"('{POD_ETHERFI}', '{NODE}', 26300000, '2026-10-29 00:00:00', '0x{'07' * 32}', 1)",
            f"('{POD_SOLO}', '0x{'99' * 20}', 26300001, '2026-10-29 00:00:12', '0x{'07' * 32}', 1)"])
    insert("int_rocketpool_minipool", "event_name, minipool_address, node_operator, event_block_number, event_date_time, transaction_hash, log_index",
           [f"('created', '{MINIPOOL}', '{OPERATOR}', 15000000, '2022-06-22 00:00:00', '0x{'08' * 32}', 1)",
            f"('destroyed', '{MINIPOOL}', '{OPERATOR}', 25000000, '2026-05-01 00:00:00', '0x{'08' * 32}', 2)"])
    insert("int_rocketpool_megapool", "megapool_address, node_operator, created_block_number, created_date_time, transaction_hash",
           [f"('{MEGAPOOL}', '{OPERATOR}', 26400000, '2026-11-16 00:00:00', '0x{'09' * 32}')"])

    for name in DECODERS:
        print(render(name) + ";")
    # Running a window again replaces its rows instead of adding to them.
    print(render("int_rocketpool_reth_event", task=1800000600) + ";")
    for name in GENERIC:
        print(render(name) + ";")

    check_decoders()
    check_rates()
    check_requests()
    check_queue_daily()
    check_flows()
    check_addresses()
    check_operators()


def check_decoders():
    burned, minted = log(26600104, 592), log(26600760, 119)
    check(f"""(SELECT groupArray((event_name, account, toString(reth_amount_wei), toString(eth_amount_wei), toString(event_date_time)))
              FROM (SELECT * FROM int_rocketpool_reth_event FINAL ORDER BY event_block_number)) = [
        ('burned', '0x{burned[5][26:]}', '{word(burned[8], 0)}', '{word(burned[8], 1)}', '2026-12-10 13:29:47'),
        ('minted', '0x{minted[5][26:]}', '{word(minted[8], 0)}', '{word(minted[8], 1)}', '2026-12-10 15:40:59')]""",
          "rETH mints and burns decoded wrongly, or read from another token or network")

    v1, v2 = log(19002312, 308), log(26605121, 61)
    check(f"""(SELECT groupArray((balances_block_number, toString(total_eth_wei), toString(staking_eth_wei), toString(reth_supply_wei),
                                  round(share_rate, 9)))
              FROM (SELECT * FROM int_rocketpool_network_balance FINAL ORDER BY event_block_number)) = [
        ({word(v1[8], 0)}, '{word(v1[8], 1)}', '{word(v1[8], 2)}', '{word(v1[8], 3)}', {round(word(v1[8], 1) / word(v1[8], 3), 9)}),
        ({int(v2[5], 16)}, '{word(v2[8], 1)}', '{word(v2[8], 2)}', '{word(v2[8], 3)}', {round(word(v2[8], 1) / word(v2[8], 3), 9)})]""",
          "Rocket Pool balances decoded wrongly, or read from another protocol contract")

    check(f"""(SELECT groupArray((node_address, event_name))
              FROM (SELECT * FROM int_etherfi_node FINAL ORDER BY event_block_number, log_index)) = [
        ('0x123966144273aa803f940aee47a6d4d7e2c36e9b', 'stake_deposit'),
        ('0x1035b78ac7e1ba55bbbd41c97574665708a6ef8f', 'stake_deposit'),
        ('{NODE}', 'node_deployed'),
        ('{NODE}', 'pubkey_linked'),
        ('{NODE}', 'validator_created')]""",
          "ether.fi nodes decoded wrongly, or read from another contract")

    liquified = log(26647038, 36)
    check(f"""(SELECT groupArray((account, toString(eeth_amount_wei), from_token, is_restaked, toString(event_date_time)))
              FROM int_etherfi_liquifier_deposit FINAL) = [
        ('0x{liquified[8][26:66]}', '{word(liquified[8], 1)}', '0x{liquified[8][154:194]}', false, '2026-12-17 02:21:59')]""",
          "Liquifier deposits decoded wrongly, or read from another contract")


def check_rates():
    v1, v2 = log(19002312, 308), log(26605121, 61)
    r1, r2 = word(v1[8], 1) / word(v1[8], 3), word(v2[8], 1) / word(v2[8], 3)
    rocketpool_apr = (r2 / r1 - 1) * 31536000 / (ts("2026-12-11 06:17:23") - ts("2024-01-14 03:02:11"))
    etherfi_apr = (1.06 / 1.05 - 1) * 31536000 / (22 * 3600)
    check(f"""(SELECT groupArray((protocol, token, round(share_rate, 6), toString(total_pooled_ether_wei), round(apr, 9)))
              FROM (SELECT * FROM fct_staking_protocol_rate_update FINAL ORDER BY protocol, event_block_number, log_index)) = [
        ('cbeth', 'cbeth', 1.1, NULL, NULL),
        ('cbeth', 'cbeth', 1.11, NULL, {round((1.11 / 1.1 - 1) * 31536000, 9)}),
        ('etherfi', 'eeth', 1.05, '{1050 * ETH}', NULL),
        ('etherfi', 'eeth', 1.06, '{1060 * ETH}', {round(etherfi_apr, 9)}),
        ('etherfi', 'eeth', 1.061, '{1061 * ETH}', NULL),
        ('lido', 'steth', 1.2, '{1200 * ETH}', 0.031),
        ('lido', 'steth', 1.2001, '{1200100 * ETH // 1000}', 0.032),
        ('lido', 'steth', 1.2008, '{1200800 * ETH // 1000}', 0.033),
        ('lido', 'steth', 1.2015, '{1201500 * ETH // 1000}', 0.034),
        ('rocketpool', 'reth', {round(r1, 6)}, '{word(v1[8], 1)}', NULL),
        ('rocketpool', 'reth', {round(r2, 6)}, '{word(v2[8], 1)}', {round(rocketpool_apr, 9)})]""",
          "rate updates or their APR wrong")

    check(f"""(SELECT groupArray((toString(day_start_date), round(share_rate, 6), toString(last_update_date_time), round(apr_7d, 9), apr_30d))
              FROM (SELECT * FROM fct_staking_protocol_rate_daily FINAL WHERE protocol = 'lido' AND day_start_date <= '2026-12-09'
                    ORDER BY day_start_date)) = [
        ('2026-12-01', 1.2, '2026-12-01 12:00:00', NULL, NULL),
        ('2026-12-02', 1.2001, '2026-12-02 12:00:00', NULL, NULL),
        ('2026-12-03', 1.2001, '2026-12-02 12:00:00', NULL, NULL),
        ('2026-12-04', 1.2001, '2026-12-02 12:00:00', NULL, NULL),
        ('2026-12-05', 1.2001, '2026-12-02 12:00:00', NULL, NULL),
        ('2026-12-06', 1.2001, '2026-12-02 12:00:00', NULL, NULL),
        ('2026-12-07', 1.2001, '2026-12-02 12:00:00', NULL, NULL),
        ('2026-12-08', 1.2001, '2026-12-02 12:00:00', {round((1.2001 / 1.2 - 1) * 365, 9)}, NULL),
        ('2026-12-09', 1.2008, '2026-12-09 12:00:00', {round((1.2008 / 1.2001 - 1) * 365 / 7, 9)}, NULL)]""",
          "daily rates carried forward or annualised wrongly")
    # 7 days after the last update the rate in effect 7 days earlier is the same update, so there is no APR.
    check(f"""(SELECT groupArray((toString(day_start_date), round(apr_7d, 9)))
              FROM (SELECT * FROM fct_staking_protocol_rate_daily FINAL
                    WHERE protocol = 'lido' AND day_start_date IN ('2026-12-15', '2026-12-16') ORDER BY day_start_date)) = [
        ('2026-12-15', {round((1.2008 / 1.2001 - 1) * 365 / 7, 9)}), ('2026-12-16', NULL)]""",
          "APR not annualised over the time between the updates it compares")
    check("""(SELECT groupArray((protocol, toString(day_start_date), round(share_rate, 6)))
              FROM (SELECT * FROM fct_staking_protocol_rate_daily FINAL
                    WHERE (protocol = 'cbeth' AND day_start_date <= '2026-12-03') OR (protocol = 'etherfi' AND day_start_date = '2026-12-05')
                    ORDER BY protocol, day_start_date)) = [
        ('cbeth', '2026-12-02', 1.1), ('cbeth', '2026-12-03', 1.11), ('etherfi', '2026-12-05', 1.061)]""",
          "daily rate takes the wrong update around midnight or within a day")
    check("""(SELECT groupArray((protocol, toString(max_day), toInt64(days)))
              FROM (SELECT protocol, max(day_start_date) AS max_day, count() AS days
                    FROM fct_staking_protocol_rate_daily FINAL GROUP BY protocol ORDER BY protocol)) = [
        ('cbeth', '2026-12-17', 16), ('etherfi', '2026-12-17', 13), ('lido', '2026-12-17', 17), ('rocketpool', '2026-12-17', 1069)]""",
          "daily rates do not run from the first update to the latest update of any protocol")


def check_requests():
    check(f"""(SELECT groupArray((protocol, queue, request_id, toString(requested_amount_wei), toString(finalized_date_time),
                                  toString(claimed_date_time), toString(claimed_eth_wei), status, toString(closed_date_time)))
              FROM (SELECT * FROM fct_staking_protocol_withdrawal_request FINAL ORDER BY protocol, queue, requested_date_time, request_id)) = [
        ('etherfi', 'priority_queue', '{PQ["aa"]}', '{ETH}', '2026-12-03 01:00:00', NULL, NULL, 'finalized', '2026-12-03 01:00:00'),
        ('etherfi', 'priority_queue', '{PQ["bb"]}', '{ETH}', NULL, NULL, NULL, 'cancelled', '2026-12-02 05:00:00'),
        ('etherfi', 'priority_queue', '{PQ["cc"]}', '{ETH}', '2026-12-03 01:00:00', '2026-12-04 01:00:00', '{ETH}', 'claimed', '2026-12-03 01:00:00'),
        ('etherfi', 'priority_queue', '{PQ["dd"]}', '{ETH}', '2026-12-03 01:00:00', NULL, NULL, 'seized', '2026-12-03 01:00:00'),
        ('etherfi', 'withdraw_request_nft', '9', '{5 * ETH}', '2026-12-02 00:00:00', '2026-12-05 00:00:00', '{4950 * ETH // 1000}', 'claimed', '2026-12-02 00:00:00'),
        ('etherfi', 'withdraw_request_nft', '11', '{6 * ETH}', '2026-12-04 00:00:00', NULL, NULL, 'finalized', '2026-12-04 00:00:00'),
        ('etherfi', 'withdraw_request_nft', '12', '{7 * ETH}', NULL, NULL, NULL, 'invalidated', '2026-12-03 01:00:00'),
        ('lido', 'withdrawal_queue', '9', '{ETH}', '2026-12-02 00:00:00', '2026-12-03 10:00:00', '{990 * ETH // 1000}', 'claimed', '2026-12-02 00:00:00'),
        ('lido', 'withdrawal_queue', '10', '{2 * ETH}', '2026-12-04 12:00:00', '2026-12-05 10:00:00', '{2 * ETH}', 'claimed', '2026-12-04 12:00:00'),
        ('lido', 'withdrawal_queue', '11', '{3 * ETH}', '2026-12-06 08:00:00', NULL, NULL, 'finalized', '2026-12-06 08:00:00'),
        ('lido', 'withdrawal_queue', '12', '{4 * ETH}', NULL, NULL, NULL, 'pending', NULL)]""",
          "withdrawal requests matched to the wrong finalization, claim or change")


def check_queue_daily():
    day = 86400
    check(f"""(SELECT groupArray((toString(day_start_date), requests, toString(requested_amount_wei), finalized, toString(finalized_amount_wei),
                                  claimed, toString(claimed_eth_wei), open_requests, toString(open_amount_wei),
                                  toString(oldest_open_request_date_time), finalize_wait_seconds_p50))
              FROM (SELECT * FROM fct_staking_protocol_withdrawal_queue_daily FINAL
                    WHERE protocol = 'lido' AND day_start_date <= '2026-12-07' ORDER BY day_start_date)) = [
        ('2026-12-01', 2, '{3 * ETH}', 0, '0', 0, '0', 2, '{3 * ETH}', '2026-12-01 10:00:00', NULL),
        ('2026-12-02', 0, '0', 1, '{ETH}', 0, '0', 1, '{2 * ETH}', '2026-12-01 11:00:00', {14 * 3600}),
        ('2026-12-03', 1, '{3 * ETH}', 0, '0', 1, '{990 * ETH // 1000}', 2, '{5 * ETH}', '2026-12-01 11:00:00', NULL),
        ('2026-12-04', 0, '0', 1, '{2 * ETH}', 0, '0', 1, '{3 * ETH}', '2026-12-03 09:00:00', {3 * day + 3600}),
        ('2026-12-05', 1, '{4 * ETH}', 0, '0', 1, '{2 * ETH}', 2, '{7 * ETH}', '2026-12-03 09:00:00', NULL),
        ('2026-12-06', 0, '0', 1, '{3 * ETH}', 0, '0', 1, '{4 * ETH}', '2026-12-05 09:00:00', {3 * day - 3600})]""",
          "daily queue counts or open requests wrong")
    check("""(SELECT groupArray((queue, toString(day_start_date), open_requests))
              FROM (SELECT * FROM fct_staking_protocol_withdrawal_queue_daily FINAL
                    WHERE protocol = 'etherfi' AND day_start_date IN ('2026-12-02', '2026-12-03', '2026-12-04')
                    ORDER BY queue, day_start_date)) = [
        ('priority_queue', '2026-12-02', 3), ('priority_queue', '2026-12-03', 0), ('priority_queue', '2026-12-04', 0),
        ('withdraw_request_nft', '2026-12-02', 2), ('withdraw_request_nft', '2026-12-03', 1), ('withdraw_request_nft', '2026-12-04', 0)]""",
          "requests closed by cancellation, invalidation or finalization still counted open")
    # Lido's last event is the finalization on 6 Dec and ether.fi's the claim on 5 Dec, which the quiet priority
    # queue runs to as well.
    check("""(SELECT groupArray((protocol, queue, toString(max_day)))
              FROM (SELECT protocol, queue, max(day_start_date) AS max_day
                    FROM fct_staking_protocol_withdrawal_queue_daily FINAL GROUP BY protocol, queue ORDER BY protocol, queue)) = [
        ('etherfi', 'priority_queue', '2026-12-05'), ('etherfi', 'withdraw_request_nft', '2026-12-05'),
        ('lido', 'withdrawal_queue', '2026-12-06')]""",
          "queue days do not end at the latest event of their protocol")


def check_flows():
    burned, minted = log(26600104, 592), log(26600760, 119)
    reth_in, reth_out = word(minted[8], 1), word(burned[8], 1)
    check(f"""(SELECT groupArray((protocol, toString(day_start_date), deposit_count, toString(deposited_wei),
                                  toString(deposited_from_lst_wei), withdrawal_requested_count,
                                  toString(withdrawal_requested_wei), withdrawal_finalized_count, toString(withdrawal_finalized_wei),
                                  withdrawal_claimed_count, toString(withdrawal_claimed_wei), toString(net_flow_wei)))
              FROM (SELECT * FROM fct_staking_protocol_flow_daily FINAL
                    WHERE (protocol = 'lido' AND day_start_date <= '2026-12-03')
                       OR (protocol = 'etherfi' AND day_start_date <= '2026-12-02')
                       OR (protocol = 'rocketpool' AND day_start_date = '2026-12-10')
                    ORDER BY protocol, day_start_date)) = [
        ('etherfi', '2026-12-01', 1, '{5 * ETH}', '0', 3, '{18 * ETH}', 0, '0', 0, '0', '{5 * ETH}'),
        ('etherfi', '2026-12-02', 0, '0', '0', 4, '{4 * ETH}', 1, '{5 * ETH}', 2, '{6990 * ETH // 1000}', '-{6990 * ETH // 1000}'),
        ('lido', '2026-12-01', 1, '{32 * ETH}', '0', 2, '{3 * ETH}', 0, '0', 0, '0', '{32 * ETH}'),
        ('lido', '2026-12-02', 0, '0', '0', 0, '0', 1, '{ETH}', 0, '0', '0'),
        ('lido', '2026-12-03', 0, '0', '0', 1, '{3 * ETH}', 0, '0', 1, '{990 * ETH // 1000}', '-{990 * ETH // 1000}'),
        ('rocketpool', '2026-12-10', 1, '{reth_in}', '0', 0, '0', 0, '0', 1, '{reth_out}', '{reth_in - reth_out}')]""",
          "daily flows wrong, or instant payouts in other tokens counted")
    check(f"""(SELECT (deposit_count, toString(deposited_from_lst_wei)) FROM fct_staking_protocol_flow_daily FINAL
               WHERE protocol = 'etherfi' AND day_start_date = '2026-12-17') = (0, '{word(log(26647038, 36)[8], 1)}')""",
          "stETH deposited through the Liquifier not reported on its own")
    check("""(SELECT groupArray((protocol, min_day, max_day))
              FROM (SELECT protocol, toString(min(day_start_date)) AS min_day, toString(max(day_start_date)) AS max_day
                    FROM fct_staking_protocol_flow_daily FINAL GROUP BY protocol ORDER BY protocol)) = [
        ('etherfi', '2026-12-01', '2026-12-17'), ('lido', '2026-12-01', '2026-12-06'), ('rocketpool', '2026-12-10', '2026-12-10')]""",
          "daily flows do not run from the first flow to the latest")


def check_addresses():
    check(f"""(SELECT groupArray((protocol, address, address_type, owner, is_primary))
              FROM (SELECT * FROM dim_staking_protocol_address FINAL ORDER BY protocol, address)) = [
        ('eigenlayer', '{POD_ETHERFI}', 'eigenpod', '{NODE}', false),
        ('eigenlayer', '{POD_SOLO}', 'eigenpod', '0x{'99' * 20}', true),
        ('etherfi', '0x1035b78ac7e1ba55bbbd41c97574665708a6ef8f', 'etherfi_node', '', true),
        ('etherfi', '0x123966144273aa803f940aee47a6d4d7e2c36e9b', 'etherfi_node', '', true),
        ('etherfi', '{NODE}', 'etherfi_node', '', true),
        ('etherfi', '{POD_ETHERFI}', 'eigenpod', '{NODE}', true),
        ('lido', '0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f', 'withdrawal_vault', '', true),
        ('rocketpool', '{MINIPOOL}', 'minipool', '{OPERATOR}', true),
        ('rocketpool', '{MEGAPOOL}', 'megapool', '{OPERATOR}', true)]""",
          "staking protocol addresses or their primary protocol wrong")
    check(f"""(SELECT toString(created_date_time) FROM dim_staking_protocol_address FINAL
               WHERE protocol = 'etherfi' AND address = '{NODE}') = '2026-10-20 16:21:35'""",
          "ether.fi node creation time is not its first event")


def check_operators():
    names = {(b, li): abi_string(log(b, li)[8], 1) for b, li in [(11483150, 245), (18293362, 218), (18293362, 226), (19520932, 261)]}
    renamed = abi_string(log(25402340, 190)[8], 0)
    check(f"""(SELECT groupArray((staking_module_id, node_operator_id, event_name, name))
              FROM (SELECT * FROM int_lido_node_operator_event FINAL ORDER BY event_block_number, log_index)) = [
        (1, 0, 'added', '{names[(11483150, 245)]}'),
        (1, 36, 'added', '{names[(18293362, 218)]}'),
        (1, 38, 'added', '{names[(18293362, 226)]}'),
        (2, 0, 'added', '{names[(19520932, 261)]}'),
        (1, 36, 'name_set', '{renamed}')]""",
          "Lido operator names decoded wrongly, or read from another contract")
    check(f"""(SELECT groupArray((staking_module_id, node_operator_id, name, toString(added_date_time)))
              FROM (SELECT * FROM dim_lido_node_operator FINAL ORDER BY staking_module_id, node_operator_id)) = [
        (1, 0, '{names[(11483150, 245)]}', '2020-12-19 10:34:44'),
        (1, 36, '{renamed}', '2023-10-06 18:51:23'),
        (1, 38, '{names[(18293362, 226)]}', '2023-10-06 18:51:23'),
        (2, 0, '{names[(19520932, 261)]}', '2024-03-26 20:20:11')]""",
          "Lido operators do not carry their latest name")


if __name__ == "__main__":
    main()
