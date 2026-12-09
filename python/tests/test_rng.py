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
            self.assertEqual([r.chance(p) for p in (0, 0.25, 0.5, 0.75, 1)], v["chance"])
            self.assertEqual([r.pick(["only"])] + [r.pick(["a", "b", "c", "d", "e"]) for _ in range(6)], v["pick"])

    def test_chance_at_its_edges_and_pick_from_nothing(self) -> None:
        r = Rng(7)
        self.assertEqual({r.chance(0) for _ in range(200)}, {False})  # float() is in [0, 1)
        self.assertEqual({r.chance(1) for _ in range(200)}, {True})
        self.assertEqual({r.pick([3]) for _ in range(20)}, {3})
        with self.assertRaisesRegex(ValueError, "pick from empty list"):
            r.pick([])
        # Every item can come up, and nothing else.
        self.assertEqual({r.pick("abc") for _ in range(200)}, set("abc"))


if __name__ == "__main__":
    unittest.main()
