import json
import os
import unittest

from raft_kv import Rng

HERE = os.path.dirname(__file__)


class RngTest(unittest.TestCase):
    def test_matches_typescript(self) -> None:
        # Vectors written by src/rng.ts (see tests/fixtures/README.md).
        with open(os.path.join(HERE, "rng_vectors.json")) as f:
            vectors = json.load(f)
        for v in vectors:
            r = Rng(v["seed"])
            self.assertEqual([r.next_u32() for _ in range(8)], v["u32"], v["seed"])
            self.assertEqual([r.float() for _ in range(4)], v["float"])
            self.assertEqual([r.int(150, 300) for _ in range(4)], v["int"])
            self.assertEqual(r.shuffle([1, 2, 3, 4, 5, 6]), v["shuffle"])
            fk = r.fork()
            self.assertEqual([fk.next_u32(), fk.next_u32()], v["forkU32"])


if __name__ == "__main__":
    unittest.main()
