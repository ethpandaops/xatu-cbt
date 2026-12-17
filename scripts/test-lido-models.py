"""Run the Lido models on mainnet log fixtures and check what they decode.

Run from the repository root with
python3 scripts/test-lido-models.py | clickhouse local --multiquery

Logs are real mainnet rows. Expected values come from parsing the same hex in Python,
not from the models. Rows marked synthetic exercise paths the real rows do not reach.
"""

import re
from pathlib import Path

NETWORK = "mainnet"
VAULT = "0xb9d7934878b5fb9610b3fe8a5e441e8fad7e293f"

KEY_218811 = "0xb6daf3a20ad318f5c0cf83260cdab45d4ec2512e543f5f513a28dfb519ee397ff866288908cf4e850b57b43be429b1b4"
KEY_218812 = "0xad174eeba31240a66d0de4194c93624978cb1b00667f9624e8f3811a0cababc55afd56cee1ba108cb81956495557f9ff"

# block_number, transaction_hash, log_index, address, topic0, topic1, topic2, topic3, data
LOGS = [
    # StakingModuleAdded for modules 1, 3 and 5.
    (17266004, "0x592d68a259af899fb435da0ac08c2fd500cb423f37f1d8ce8e3120cb84186b21", 99, "0xfddf38947afb03c621c71b06c9c70bce73f12999",
     "0x43b5213f0e1666cd0b8692a73686164c94deb955a59c65e10dee8bb958e7ce3e", "0x0000000000000000000000000000000000000000000000000000000000000001", None, None,
     "0x00000000000000000000000055032650b14df07b85bf18a3a3ec8e0af2e028d50000000000000000000000000000000000000000000000000000000000000060000000000000000000000000a818ff9ec93122bf9401ab4340c42de638cd600a0000000000000000000000000000000000000000000000000000000000000012637572617465642d6f6e636861696e2d76310000000000000000000000000000"),
    (21043699, "0x0078b3e0cecb3b50c78a22e0b1a985e6cde3bf431e9cb3b2ba4e50260122d542", 594, "0xfddf38947afb03c621c71b06c9c70bce73f12999",
     "0x43b5213f0e1666cd0b8692a73686164c94deb955a59c65e10dee8bb958e7ce3e", "0x0000000000000000000000000000000000000000000000000000000000000003", None, None,
     "0x000000000000000000000000da7de2ecddfccc6c3af10108db212acbbf9ea83f00000000000000000000000000000000000000000000000000000000000000600000000000000000000000003e40d73eb977dc6a537af587d48316fee66e9c8c0000000000000000000000000000000000000000000000000000000000000011436f6d6d756e697479205374616b696e67000000000000000000000000000000"),
    (26255782, "0x59a768998d7ab2271285a08b4d498813c0de61e69525703e3b50e67d191b3bf8", 10, "0xfddf38947afb03c621c71b06c9c70bce73f12999",
     "0x43b5213f0e1666cd0b8692a73686164c94deb955a59c65e10dee8bb958e7ce3e", "0x0000000000000000000000000000000000000000000000000000000000000005", None, None,
     "0x000000000000000000000000792cd25e4ae3578375031fb55e048e163a804f7b00000000000000000000000000000000000000000000000000000000000000600000000000000000000000003e40d73eb977dc6a537af587d48316fee66e9c8c0000000000000000000000000000000000000000000000000000000000000016436f6d6d756e697479205374616b696e67203078303200000000000000000000"),
    # SigningKeyAdded in the curated module for operator 0: the key of validator 218811.
    (12997897, "0x6cd77b0ae3d7db6ea199dc2551d630786fe81d7d20d36cd1f6dea1b5665fd6f7", 415, "0x55032650b14df07b85bf18a3a3ec8e0af2e028d5",
     "0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89", "0x0000000000000000000000000000000000000000000000000000000000000000", None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030b6daf3a20ad318f5c0cf83260cdab45d4ec2512e543f5f513a28dfb519ee397ff866288908cf4e850b57b43be429b1b400000000000000000000000000000000"),
    # Synthetic: the operator added 218811's key a second time and removed one copy, so it stays registered.
    (12997897, "0x6cd77b0ae3d7db6ea199dc2551d630786fe81d7d20d36cd1f6dea1b5665fd6f7", 416, "0x55032650b14df07b85bf18a3a3ec8e0af2e028d5",
     "0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89", "0x0000000000000000000000000000000000000000000000000000000000000000", None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030b6daf3a20ad318f5c0cf83260cdab45d4ec2512e543f5f513a28dfb519ee397ff866288908cf4e850b57b43be429b1b400000000000000000000000000000000"),
    (13002719, "0x" + "22" * 32, 7, "0x55032650b14df07b85bf18a3a3ec8e0af2e028d5",
     "0xea4b75aaf57196f73d338cadf79ecd0a437902e2dd0d2c4c2cf3ea71b8ab27b9", "0x0000000000000000000000000000000000000000000000000000000000000000", None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030b6daf3a20ad318f5c0cf83260cdab45d4ec2512e543f5f513a28dfb519ee397ff866288908cf4e850b57b43be429b1b400000000000000000000000000000000"),
    # Synthetic: the community module registers 218811's key again, later, for another operator.
    # The earlier curated registration keeps the validator.
    (26500001, "0x" + "55" * 32, 2, "0xda7de2ecddfccc6c3af10108db212acbbf9ea83f", "0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89", "0x" + "00" * 30 + "0266", None, None, "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030" + KEY_218811[2:] + "0" * 32),
    # Synthetic: the curated module adds 218812's key and removes it, then the community module
    # registers it. The registered copy wins over the earlier removed one.
    (26400000, "0x" + "66" * 32, 1, "0x55032650b14df07b85bf18a3a3ec8e0af2e028d5", "0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89", "0x" + "00" * 31 + "05", None, None, "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030" + KEY_218812[2:] + "0" * 32),
    (26400001, "0x" + "66" * 32, 2, "0x55032650b14df07b85bf18a3a3ec8e0af2e028d5", "0xea4b75aaf57196f73d338cadf79ecd0a437902e2dd0d2c4c2cf3ea71b8ab27b9", "0x" + "00" * 31 + "05", None, None, "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030" + KEY_218812[2:] + "0" * 32),
    (26500002, "0x" + "77" * 32, 1, "0xda7de2ecddfccc6c3af10108db212acbbf9ea83f", "0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89", "0x" + "00" * 30 + "0266", None, None, "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030" + KEY_218812[2:] + "0" * 32),
    # SigningKeyAdded from a contract that is not a Lido module.
    (15637089, "0xf0423c71ef5c41f2061028acf72858bce0cc02366f5947b7d4f1d8dcc1ad1e64", 329, "0xe44ea0da1af66380c633d44f6c4fc64df5400da6",
     "0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89", "0x0000000000000000000000000000000000000000000000000000000000000000", None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030a016718af032b7c8cf6905feec223ad4cf70159f357fb68ac26bef19848b87b8e57ff4d529de27a5316b92c092d38b9500000000000000000000000000000000"),
    # Synthetic: the community module adds the key it removes below.
    (26500000, "0x" + "11" * 32, 1, "0xda7de2ecddfccc6c3af10108db212acbbf9ea83f",
     "0xc77a17d6b857abe6d6e6c37301621bc72c4dd52fa8830fb54dfa715c04911a89", "0x0000000000000000000000000000000000000000000000000000000000000266", None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030b43ebc004010f70550a58f717e12a3be9604c228414fea42bb92a14426580841a27152c2cfff18e9e77b039c725486a700000000000000000000000000000000"),
    # SigningKeyRemoved in the community module for operator 614.
    (26521267, "0xeae6c0a9c751a22c036f38e16efb1be87c43df828f39fd15a249c29c49b61197", 503, "0xda7de2ecddfccc6c3af10108db212acbbf9ea83f",
     "0xea4b75aaf57196f73d338cadf79ecd0a437902e2dd0d2c4c2cf3ea71b8ab27b9", "0x0000000000000000000000000000000000000000000000000000000000000266", None, None,
     "0x00000000000000000000000000000000000000000000000000000000000000200000000000000000000000000000000000000000000000000000000000000030b43ebc004010f70550a58f717e12a3be9604c228414fea42bb92a14426580841a27152c2cfff18e9e77b039c725486a700000000000000000000000000000000"),
    # ValidatorExitRequest from the exit bus oracle for validators 218811 and 218812.
    (26645740, "0x32116a7f0dc3a713a427b3897ab84b4812b8ea4191695e66abd4ce667987c5a2", 249, "0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000000000000000000000000356bb",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b230a270000000000000000000000000000000000000000000000000000000000000030b6daf3a20ad318f5c0cf83260cdab45d4ec2512e543f5f513a28dfb519ee397ff866288908cf4e850b57b43be429b1b400000000000000000000000000000000"),
    (26645740, "0x32116a7f0dc3a713a427b3897ab84b4812b8ea4191695e66abd4ce667987c5a2", 250, "0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000000000000000000000000356bc",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b230a270000000000000000000000000000000000000000000000000000000000000030ad174eeba31240a66d0de4194c93624978cb1b00667f9624e8f3811a0cababc55afd56cee1ba108cb81956495557f9ff00000000000000000000000000000000"),
    # Synthetic: a request for validator 218813 after its exit started.
    (26646400, "0x" + "44" * 32, 3, "0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000000000000000000000000356bd",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b231a5b0000000000000000000000000000000000000000000000000000000000000030" + "bb" * 48 + "0" * 32),
    # Synthetic: a second request for 218811, after its first.
    (26646553, "0x" + "88" * 32, 1, "0x0de4ea0184c2ad0baca7183356aea5b8d5bf5c6e",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x00000000000000000000000000000000000000000000000000000000000356bb",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b231a5b0000000000000000000000000000000000000000000000000000000000000030" + KEY_218811[2:] + "0" * 32),
    # The same event from another contract, for validator 2178855, which is not Lido's.
    (26642343, "0xa68c2683a786d25dd38c1c7714526447421d34ff1b9dbea06d7f87fe6e7df2df", 391, "0xec5a321358f1e8b60ae458171521f99c7bad4bbe",
     "0x96395f55c4997466e5035d777f0e1ba82b8cae217aaad05cf07839eb7c75bcf2", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x0000000000000000000000000000000000000000000000000000000000000000", "0x0000000000000000000000000000000000000000000000000000000000213f27",
     "0x0000000000000000000000000000000000000000000000000000000000000040000000000000000000000000000000000000000000000000000000006b226a670000000000000000000000000000000000000000000000000000000000000030a0f8c91ddb21b6a044eb81573f153420ffa9192dae72ebcf8b3493115fafd36e5185d7a67b4daf25c82fdc553f3a484a00000000000000000000000000000000"),
    # Withdrawal queue: a request, a finalization and a claim.
    (26646553, "0x8c243c0e660e4ff539e1fa4267756d038a062b9e3879c1faea0f16cdaa0bbe19", 448, "0x889edc2edab5f40e902b864ad4d7ade8e412f9b1",
     "0xf0cb471f23fb74ea44b8252eb1881a2dca546288d9f6e90d1a0e82fe0ed342ab", "0x0000000000000000000000000000000000000000000000000000000000023601",
     "0x0000000000000000000000001b7a4c3797236a1c37f8741c0be35c2c72736fff", "0x0000000000000000000000001b7a4c3797236a1c37f8741c0be35c2c72736fff",
     "0x0000000000000000000000000000000000000000000000241eb43745a092d8ad00000000000000000000000000000000000000000000001cd9622e8ed8e9a50b"),
    (26642853, "0xbff32124eb4cfeac159dc194ee1337ce03999c079b162544a18827317ab9068b", 340, "0x889edc2edab5f40e902b864ad4d7ade8e412f9b1",
     "0x197874c72af6a06fb0aa4fab45fd39c7cb61ac0992159872dc3295207da7e9eb", "0x000000000000000000000000000000000000000000000000000000000002322b",
     "0x000000000000000000000000000000000000000000000000000000000002322d", None,
     "0x0000000000000000000000000000000000000000000000a2a15d09519be00000000000000000000000000000000000000000000000000081f9aeeb081d141ab7000000000000000000000000000000000000000000000000000000006b22825b"),
    (26646369, "0xd37faa1dae55397dc8cb1c25bc4cdb507fc68d98259e084436114185d00d5eaa", 325, "0x889edc2edab5f40e902b864ad4d7ade8e412f9b1",
     "0x6ad26c5e238e7d002799f9a5db07e81ef14e37386ae03496d7a7ef04713e145b", "0x0000000000000000000000000000000000000000000000000000000000023210",
     "0x0000000000000000000000007e4be5f8c6f4acbdacab3954f3bf42bedd6e6b50", "0x0000000000000000000000007e4be5f8c6f4acbdacab3954f3bf42bedd6e6b50",
     "0x0000000000000000000000000000000000000000000000003ffb887a3bc59b0e"),
    # Synthetic: a claim sent to an address other than the owner.
    (26646400, "0x" + "33" * 32, 9, "0x889edc2edab5f40e902b864ad4d7ade8e412f9b1",
     "0x6ad26c5e238e7d002799f9a5db07e81ef14e37386ae03496d7a7ef04713e145b", "0x0000000000000000000000000000000000000000000000000000000000023211",
     "0x000000000000000000000000" + "ab" * 20, "0x000000000000000000000000" + "cd" * 20,
     "0x0000000000000000000000000000000000000000000000000de0b6b3a7640000"),
    # WithdrawalRequested from another contract.
    (22473065, "0xf0fe45980dd9632f50fb62cd39fe64296101d985aa363e46cebe9f66bd16bf86", 43, "0x1a446dbaa871cf0fe8322c4a4b6060839383c65d",
     "0xf0cb471f23fb74ea44b8252eb1881a2dca546288d9f6e90d1a0e82fe0ed342ab", "0x0000000000000000000000000000000000000000000000000000000000000001",
     "0x00000000000000000000000000cc564cb2b93b7ba5467b92d35dc845115b524d", "0x00000000000000000000000000cc564cb2b93b7ba5467b92d35dc845115b524d",
     "0x000000000000000000000000000000000000000000000000000aa87bee538000000000000000000000000000000000000000000000000000000aa87bee538000"),
    # The oracle report's events copied by another contract.
    (22473065, "0x" + "99" * 32, 1, "0x1a446dbaa871cf0fe8322c4a4b6060839383c65d",
     "0xff08c3ef606d198e316ef5b822193c489965899eb4e3c248cea1a4626c3eda50", "0x000000000000000000000000000000000000000000000000000000006b227d4b", None, None,
     "0x0000000000000000000000000000000000000000000000000000000000015180000000000000000000000000000000000000000000065f4cec5339a58d5918d300000000000000000000000000000000000000000007fa4d97878ad5eaa63041000000000000000000000000000000000000000000065ecde4ac6669252fb4d700000000000000000000000000000000000000000007f9cfdbd8376d098c44cc000000000000000000000000000000000000000000000002f20817cbb4eab6bb"),
    (22473065, "0x" + "99" * 32, 2, "0x1a446dbaa871cf0fe8322c4a4b6060839383c65d",
     "0x92dd3cb149a1eebd51fd8c2a3653fd96f30c4ac01d4f850fc16d46abd6c3e92f", "0x000000000000000000000000000000000000000000000000000000006b227d4b", None, None,
     "0x00000000000000000000000000000000000000000007f860b3828cb533c68c0000000000000000000000000000000000000000000007f87aa46078f6fdbdbe0000000000000000000000000000000000000000000000000946d690ed1589c600000000000000000000000000000000000000000000000001a8fa94da3946cbff000000000000000000000000000000000000000000000022faaba823eb478788"),
    # The oracle report of 2026-12-16: ETHDistributed and TokenRebased.
    (26642853, "0xbff32124eb4cfeac159dc194ee1337ce03999c079b162544a18827317ab9068b", 343, "0xae7ab96520de3a18e5e111b5eaab095312d7fe84",
     "0x92dd3cb149a1eebd51fd8c2a3653fd96f30c4ac01d4f850fc16d46abd6c3e92f", "0x000000000000000000000000000000000000000000000000000000006b227d4b", None, None,
     "0x00000000000000000000000000000000000000000007f860b3828cb533c68c0000000000000000000000000000000000000000000007f87aa46078f6fdbdbe0000000000000000000000000000000000000000000000000946d690ed1589c600000000000000000000000000000000000000000000000001a8fa94da3946cbff000000000000000000000000000000000000000000000022faaba823eb478788"),
    (26642853, "0xbff32124eb4cfeac159dc194ee1337ce03999c079b162544a18827317ab9068b", 370, "0xae7ab96520de3a18e5e111b5eaab095312d7fe84",
     "0xff08c3ef606d198e316ef5b822193c489965899eb4e3c248cea1a4626c3eda50", "0x000000000000000000000000000000000000000000000000000000006b227d4b", None, None,
     "0x0000000000000000000000000000000000000000000000000000000000015180000000000000000000000000000000000000000000065f4cec5339a58d5918d300000000000000000000000000000000000000000007fa4d97878ad5eaa63041000000000000000000000000000000000000000000065ecde4ac6669252fb4d700000000000000000000000000000000000000000007f9cfdbd8376d098c44cc000000000000000000000000000000000000000000000002f20817cbb4eab6bb"),
]

BLOCKS = {
    13002719: "2021-08-11 08:00:00", 26646400: "2026-12-17 00:13:47", 12997897: "2021-08-10 14:08:25", 15637089: "2022-09-29 06:03:23", 17266004: "2023-05-15 15:15:59",
    21043699: "2024-10-25 16:03:23", 22473065: "2025-05-13 08:18:11", 26255782: "2026-10-23 14:00:11",
    26400000: "2026-11-12 12:00:11", 26400001: "2026-11-12 12:00:23",
    26500000: "2026-11-26 13:00:11", 26500001: "2026-11-26 13:00:23", 26500002: "2026-11-26 13:00:35", 26521267: "2026-11-29 13:39:35", 26642343: "2026-12-16 10:39:35",
    26642853: "2026-12-16 12:21:47", 26645740: "2026-12-16 22:01:11", 26646369: "2026-12-17 00:07:35",
    26646553: "2026-12-17 00:44:35",
}

KEY_REMOVED = "0xb43ebc004010f70550a58f717e12a3be9604c228414fea42bb92a14426580841a27152c2cfff18e9e77b039c725486a7"
KEY_OTHER_CONTRACT = "0xa016718af032b7c8cf6905feec223ad4cf70159f357fb68ac26bef19848b87b8e57ff4d529de27a5316b92c092d38b95"

# Synthetic validators: index, pubkey, then (epoch, withdrawal credentials) for each credential it has had.
LIDO_01 = "0x010000000000000000000000" + VAULT[2:]
LIDO_02 = "0x020000000000000000000000" + VAULT[2:]
OTHER = "0x01000000000000000000000019da234f19f59167c996146511258d090f8dc10f"
VALIDATORS = [
    (0, "0x" + "aa" * 48, [(496000, LIDO_01)]),
    (218811, KEY_218811, [(0, "0x00" + "67" * 31), (496000, LIDO_01)]),
    (218812, KEY_218812, [(496000, LIDO_01)]),
    (218813, "0x" + "bb" * 48, [(496000, LIDO_02)]),
    (218814, "0x" + "dd" * 48, [(496000, LIDO_01)]),
    (218815, "0x" + "ee" * 48, [(496000, LIDO_02)]),
    (218816, "0x" + "ff" * 48, [(496000, LIDO_01)]),
    (218817, "0x" + "ab" * 48, [(496000, LIDO_01)]),
    (999, KEY_REMOVED, [(496000, OTHER)]),
    (1000, KEY_OTHER_CONTRACT, [(496000, OTHER)]),
    (2178855, "0x" + "cc" * 48, [(496000, OTHER)]),
]

# Synthetic validator events: validator_index, event_type, slot, slot_start_date_time, counterparty.
VALIDATOR_EVENTS = [
    (218811, "deposit", 1000, "2021-08-11 00:00:23", None),
    (218811, "voluntary_exit", 13900000, "2026-12-17 00:00:23", None),
    (0, "voluntary_exit", 13800000, "2026-12-01 00:00:23", None),
    (218813, "voluntary_exit", 13850005, "2026-12-08 00:01:23", None),
    (218813, "exit_request", 13850000, "2026-12-08 00:00:23", None),
    (999, "slashed", 13860000, "2026-12-09 00:00:23", None),
    (2178855, "voluntary_exit", 13900001, "2026-12-17 00:00:35", None),
    # Consolidated into a Lido validator, into a validator outside Lido, and triggered with no request.
    (218814, "consolidation_source", 13870000, "2026-12-10 00:00:23", 218811),
    (218816, "consolidation_source", 13870001, "2026-12-10 00:00:35", 2178855),
    (218815, "exit_request", 13880000, "2026-12-12 00:00:23", None),
    (218817, "slashed", 13890000, "2026-12-14 00:00:23", None),
]

# Synthetic withdrawal queue for the daily rollup: event_name, from, to, stETH, shares, ETH, day.
ETH = 10**18
QUEUE = [
    ("requested", 1, 1, 10 * ETH, 8 * ETH, 0, "2026-01-01"),
    ("requested", 2, 2, 20 * ETH, 16 * ETH, 0, "2026-01-01"),
    ("requested", 3, 3, 30 * ETH, 24 * ETH, 0, "2026-01-02"),
    ("finalized", 1, 2, 0, 24 * ETH, 29 * ETH, "2026-01-02"),
    ("claimed", 1, 1, 0, 0, 9 * ETH, "2026-01-04"),
    ("finalized", 3, 3, 0, 24 * ETH, 30 * ETH, "2026-01-04"),
]


def log(block, log_index):
    return next(row for row in LOGS if row[0] == block and row[2] == log_index)


def word(data, n):
    return int(data[2 + 64 * n: 2 + 64 * (n + 1)], 16)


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
        r'{{ if eq \.env\.NETWORK "(\w+)" }}(.*?){{ else if eq \.env\.NETWORK "(\w+)" }}(.*?){{ else }}(.*?){{ end }}',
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


def main():
    print("""
CREATE TABLE canonical_execution_logs (block_number UInt64, transaction_hash FixedString(66), log_index UInt32,
    address String, topic0 String, topic1 Nullable(String), topic2 Nullable(String), topic3 Nullable(String),
    data Nullable(String), meta_network_name String) ENGINE=ReplacingMergeTree ORDER BY (block_number, log_index);
CREATE TABLE canonical_execution_block (block_number UInt64, block_date_time DateTime64(3), meta_network_name String)
    ENGINE=ReplacingMergeTree ORDER BY block_number;
CREATE TABLE canonical_beacon_validators_withdrawal_credentials (epoch UInt32, `index` UInt32, withdrawal_credentials String,
    meta_network_name String) ENGINE=ReplacingMergeTree ORDER BY (`index`, withdrawal_credentials);
CREATE TABLE canonical_beacon_validators_pubkeys (epoch UInt32, `index` UInt32, pubkey String, meta_network_name String)
    ENGINE=ReplacingMergeTree ORDER BY (`index`, pubkey);
CREATE TABLE fct_validator_event (validator_index UInt32, event_type String, slot UInt32, slot_start_date_time DateTime,
    counterparty_validator_index Nullable(UInt32))
    ENGINE=ReplacingMergeTree ORDER BY (validator_index, slot_start_date_time, event_type);
""")
    for name in ["int_lido_staking_module", "int_lido_signing_key", "int_lido_exit_request", "int_lido_withdrawal_queue_event",
                 "fct_lido_oracle_report", "fct_lido_withdrawal_queue_daily", "fct_lido_validator", "fct_lido_validator_exit"]:
        target(name)

    rows = ",\n".join(
        f"({b}, '{tx}', {li}, '{addr}', '{t0}', {sql_str(t1)}, {sql_str(t2)}, {sql_str(t3)}, '{data}', '{NETWORK}')"
        for b, tx, li, addr, t0, t1, t2, t3, data in LOGS
    )
    print(f"INSERT INTO canonical_execution_logs VALUES\n{rows};")
    # Another network's copy of every log must not be read.
    print("INSERT INTO canonical_execution_logs SELECT block_number, transaction_hash, log_index + 1000, address, topic0, "
          "topic1, topic2, topic3, data, 'hoodi' FROM canonical_execution_logs;")
    print("INSERT INTO canonical_execution_block VALUES " + ", ".join(f"({b}, '{t}', '{NETWORK}')" for b, t in BLOCKS.items()) + ";")
    print("INSERT INTO canonical_beacon_validators_withdrawal_credentials VALUES " + ", ".join(
        f"({epoch}, {index}, '{wc}', '{NETWORK}')" for index, _, history in VALIDATORS for epoch, wc in history) + ";")
    print("INSERT INTO canonical_beacon_validators_pubkeys VALUES " + ", ".join(
        f"(496000, {index}, '{pubkey}', '{NETWORK}')" for index, pubkey, _ in VALIDATORS) + ";")
    print("INSERT INTO fct_validator_event VALUES " + ", ".join(
        f"({v}, '{t}', {s}, '{d}', {'NULL' if c is None else c})" for v, t, s, d, c in VALIDATOR_EVENTS) + ";")

    for name in ["int_lido_staking_module", "int_lido_signing_key", "int_lido_exit_request", "int_lido_withdrawal_queue_event",
                 "fct_lido_oracle_report"]:
        print(render(name) + ";")
    # A window that ends before an event must not include it.
    print("TRUNCATE TABLE int_lido_exit_request;")
    print(render("int_lido_exit_request", start=0, end=26645739) + ";")
    check("(SELECT count() FROM int_lido_exit_request) = 0", "exit requests outside the window were read")
    # A window that starts at an event's block must include it.
    print(render("int_lido_exit_request", start=26645740, end=26645740) + ";")
    check("(SELECT count() FROM int_lido_exit_request) = 2", "exit requests at the window start were dropped")
    print(render("int_lido_exit_request") + ";")
    # Running a window again replaces its rows instead of adding to them.
    print(render("int_lido_exit_request", task=1800000600) + ";")
    print(render("fct_lido_validator") + ";")
    print(render("fct_lido_validator_exit") + ";")

    check("""(SELECT groupArray((staking_module_id, module_address, name, toString(event_date_time)))
              FROM (SELECT * FROM int_lido_staking_module FINAL ORDER BY staking_module_id)) = [
        (1, '0x55032650b14df07b85bf18a3a3ec8e0af2e028d5', 'curated-onchain-v1', '2023-05-15 15:15:59'),
        (3, '0xda7de2ecddfccc6c3af10108db212acbbf9ea83f', 'Community Staking', '2024-10-25 16:03:23'),
        (5, '0x792cd25e4ae3578375031fb55e048e163a804f7b', 'Community Staking 0x02', '2026-10-23 14:00:11')]""",
          "staking modules decoded wrongly")

    check(f"""(SELECT groupArray((event_name, module_address, node_operator_id, pubkey))
              FROM (SELECT * FROM int_lido_signing_key FINAL ORDER BY event_block_number, log_index)) = [
        ('added', '0x55032650b14df07b85bf18a3a3ec8e0af2e028d5', 0, '{KEY_218811}'),
        ('added', '0x55032650b14df07b85bf18a3a3ec8e0af2e028d5', 0, '{KEY_218811}'),
        ('removed', '0x55032650b14df07b85bf18a3a3ec8e0af2e028d5', 0, '{KEY_218811}'),
        ('added', '0xe44ea0da1af66380c633d44f6c4fc64df5400da6', 0, '{KEY_OTHER_CONTRACT}'),
        ('added', '0x55032650b14df07b85bf18a3a3ec8e0af2e028d5', 5, '{KEY_218812}'),
        ('removed', '0x55032650b14df07b85bf18a3a3ec8e0af2e028d5', 5, '{KEY_218812}'),
        ('added', '0xda7de2ecddfccc6c3af10108db212acbbf9ea83f', 614, '{KEY_REMOVED}'),
        ('added', '0xda7de2ecddfccc6c3af10108db212acbbf9ea83f', 614, '{KEY_218811}'),
        ('added', '0xda7de2ecddfccc6c3af10108db212acbbf9ea83f', 614, '{KEY_218812}'),
        ('removed', '0xda7de2ecddfccc6c3af10108db212acbbf9ea83f', 614, '{KEY_REMOVED}')]""",
          "signing keys decoded wrongly")

    check(f"""(SELECT groupArray((validator_index, staking_module_id, node_operator_id, pubkey, toString(event_date_time)))
              FROM (SELECT * FROM int_lido_exit_request FINAL ORDER BY validator_index, event_block_number)) = [
        (218811, 1, 0, '{KEY_218811}', '2026-12-16 22:01:11'),
        (218811, 1, 0, '{KEY_218811}', '2026-12-17 00:44:35'),
        (218812, 1, 0, '{KEY_218812}', '2026-12-16 22:01:11'),
        (218813, 1, 0, '0x{"bb" * 48}', '2026-12-17 00:13:47')]""",
          "exit requests decoded wrongly, or read from another contract or network")

    request, finalized = log(26646553, 448), log(26642853, 340)
    claimed, redirected = log(26646369, 325), log(26646400, 9)
    check(f"""(SELECT groupArray((event_name, request_id_from, request_id_to, requestor, owner, receiver,
                                  toString(steth_amount_wei), toString(shares), toString(eth_amount_wei)))
              FROM (SELECT * FROM int_lido_withdrawal_queue_event FINAL ORDER BY event_name, request_id_from)) = [
        ('claimed', {int(claimed[5], 16)}, {int(claimed[5], 16)}, '', '0x{claimed[6][26:]}', '0x{claimed[7][26:]}',
         '0', '0', '{word(claimed[8], 0)}'),
        ('claimed', {int(redirected[5], 16)}, {int(redirected[5], 16)}, '', '0x{"ab" * 20}', '0x{"cd" * 20}',
         '0', '0', '{ETH}'),
        ('finalized', {int(finalized[5], 16)}, {int(finalized[6], 16)}, '', '', '',
         '0', '{word(finalized[8], 1)}', '{word(finalized[8], 0)}'),
        ('requested', {int(request[5], 16)}, {int(request[5], 16)}, '0x{request[6][26:]}', '0x{request[7][26:]}', '',
         '{word(request[8], 0)}', '{word(request[8], 1)}', '0')]""",
          "withdrawal queue events decoded wrongly, or read from another contract")

    distributed, rebased = log(26642853, 343)[8], log(26642853, 370)[8]
    elapsed, pre_shares, pre_ether, post_shares, post_ether, fees = (word(rebased, n) for n in range(6))
    share_rate = post_ether / post_shares
    apr = (share_rate / (pre_ether / pre_shares) - 1) * 31536000 / elapsed
    check(f"""(SELECT count() = 1 AND any(toString(report_date_time)) = '2026-12-16 12:00:11'
                AND any(time_elapsed_seconds) = {elapsed}
                AND any(toString(pre_total_pooled_ether_wei)) = '{pre_ether}' AND any(toString(pre_total_shares)) = '{pre_shares}'
                AND any(toString(post_total_pooled_ether_wei)) = '{post_ether}' AND any(toString(post_total_shares)) = '{post_shares}'
                AND any(toString(shares_minted_as_fees)) = '{fees}'
                AND any(toString(pre_cl_balance_wei)) = '{word(distributed, 0)}'
                AND any(toString(post_cl_balance_wei)) = '{word(distributed, 1)}'
                AND any(toString(withdrawals_withdrawn_wei)) = '{word(distributed, 2)}'
                AND any(toString(el_rewards_withdrawn_wei)) = '{word(distributed, 3)}'
                AND any(toString(post_buffered_ether_wei)) = '{word(distributed, 4)}'
                AND abs(any(share_rate) - {share_rate!r}) < 1e-12 AND abs(any(apr) - {apr!r}) < 1e-12
                AND any(log_index) = 370 AND any(toString(event_date_time)) = '2026-12-16 12:21:47'
              FROM fct_lido_oracle_report FINAL)""",
          "oracle report decoded wrongly")
    # Lido's API gave 2.327% for this report.
    check("(SELECT abs(any(apr) - 0.02327) < 0.00005 FROM fct_lido_oracle_report FINAL)", "APR differs from the value Lido published")

    check(f"""(SELECT groupArray((validator_index, pubkey, withdrawal_address, lido_withdrawal_credentials,
                                  staking_module_id, node_operator_id, signing_key_removed, toString(created_date_time)))
              FROM (SELECT * FROM fct_lido_validator FINAL ORDER BY validator_index)) = [
        (0, '0x{"aa" * 48}', '{VAULT}', true, NULL, NULL, false, NULL),
        (999, '{KEY_REMOVED}', '0x19da234f19f59167c996146511258d090f8dc10f', false, 3, 614, true, '2026-11-26 13:00:11'),
        (218811, '{KEY_218811}', '{VAULT}', true, 1, 0, false, '2021-08-10 14:08:25'),
        (218812, '{KEY_218812}', '{VAULT}', true, 3, 614, false, '2026-11-26 13:00:35'),
        (218813, '0x{"bb" * 48}', '{VAULT}', true, NULL, NULL, false, NULL),
        (218814, '0x{"dd" * 48}', '{VAULT}', true, NULL, NULL, false, NULL),
        (218815, '0x{"ee" * 48}', '{VAULT}', true, NULL, NULL, false, NULL),
        (218816, '0x{"ff" * 48}', '{VAULT}', true, NULL, NULL, false, NULL),
        (218817, '0x{"ab" * 48}', '{VAULT}', true, NULL, NULL, false, NULL)]""",
          "Lido validators selected or labelled wrongly")

    check("""(SELECT groupArray((validator_index, status, request_count, staking_module_id, exit_type, exit_slot,
                                 request_to_exit_seconds, first_request_block_number))
              FROM (SELECT * FROM fct_lido_validator_exit FINAL ORDER BY validator_index)) = [
        (0, 'exited_without_request', 0, NULL, 'voluntary_exit', 13800000, NULL, NULL),
        (218811, 'exited_after_request', 2, 1, 'voluntary_exit', 13900000, 7152, 26645740),
        (218812, 'requested_not_exited', 1, 1, NULL, NULL, NULL, 26645740),
        (218813, 'exited_before_request', 1, 1, 'exit_request', 13850000, NULL, 26646400),
        (218814, 'consolidated_within_lido', 0, NULL, 'consolidation_source', 13870000, NULL, NULL),
        (218815, 'triggered_by_module', 0, NULL, 'exit_request', 13880000, NULL, NULL),
        (218816, 'exited_without_request', 0, NULL, 'consolidation_source', 13870001, NULL, NULL),
        (218817, 'exited_without_request', 0, NULL, 'slashed', 13890000, NULL, NULL)]""",
          "exits compared with requests wrongly")

    print("TRUNCATE TABLE int_lido_withdrawal_queue_event;")
    print(render("fct_lido_withdrawal_queue_daily") + ";")
    check("(SELECT count() FROM fct_lido_withdrawal_queue_daily) = 0", "an empty withdrawal queue wrote days")
    print("INSERT INTO int_lido_withdrawal_queue_event (updated_date_time, event_name, request_id_from, request_id_to, "
          "steth_amount_wei, shares, eth_amount_wei, event_block_number, event_date_time, transaction_hash, log_index) VALUES " +
          ", ".join(f"(now(), '{e}', {f}, {t}, {s}, {sh}, {eth}, {i}, '{d} 12:00:00', '0x{i:064x}', {i})"
                    for i, (e, f, t, s, sh, eth, d) in enumerate(QUEUE)) + ";")
    print(render("fct_lido_withdrawal_queue_daily") + ";")
    check(f"""(SELECT groupArray((toString(day_start_date), requests, toString(steth_requested_wei), finalized_requests,
                                  toString(eth_finalized_wei), claims, toString(eth_claimed_wei), last_request_id,
                                  last_finalized_request_id, unfinalized_requests, toString(unfinalized_steth_wei)))
              FROM (SELECT * FROM fct_lido_withdrawal_queue_daily FINAL ORDER BY day_start_date LIMIT 4)) = [
        ('2026-01-01', 2, '{30 * ETH}', 0, '0', 0, '0', 2, 0, 2, '{30 * ETH}'),
        ('2026-01-02', 1, '{30 * ETH}', 2, '{29 * ETH}', 0, '0', 3, 2, 1, '{30 * ETH}'),
        ('2026-01-03', 0, '0', 0, '0', 0, '0', 3, 2, 1, '{30 * ETH}'),
        ('2026-01-04', 0, '0', 1, '{30 * ETH}', 1, '{9 * ETH}', 3, 3, 0, '0')]""",
          "withdrawal queue days rolled up wrongly")
    check("""(SELECT max(day_start_date) = today() AND count() = today() - toDate('2026-01-01') + 1
                AND argMax(unfinalized_requests, day_start_date) = 0 FROM fct_lido_withdrawal_queue_daily FINAL)""",
          "withdrawal queue days stop before today")


if __name__ == "__main__":
    main()
