"""raft_kv.linearizability: the hand-built cases of test/linearizability.test.ts, and the same verdicts
as the TypeScript checker on 400 random histories (lin_vectors.json, from lin_vectors.ts)."""

import json
import os
import unittest
from typing import Any, Optional

from raft_kv.linearizability import check_history, check_key

_n = 0


def op(kind: str, value: str, call: int, ret: Optional[int], result: Optional[str] = None, key: str = "k") -> dict[str, Any]:
    global _n
    _n += 1
    return {"id": f"o{_n}", "key": key, "kind": kind, "value": value, "call": call, "ret": ret, "result": result}


def put(v: str, c: int, r: Optional[int]) -> dict[str, Any]:
    return op("put", v, c, r)


def append(v: str, c: int, r: Optional[int]) -> dict[str, Any]:
    return op("append", v, c, r)


def get(result: Optional[str], c: int, r: Optional[int]) -> dict[str, Any]:
    return op("get", "", c, r, result)


class HandBuilt(unittest.TestCase):
    def test_sequential_and_stale(self) -> None:
        self.assertIs(check_key([put("a", 0, 1), append("b", 2, 3), get("ab", 4, 5)]), True)
        self.assertIs(check_key([put("a", 0, 1), put("b", 2, 3), get("a", 4, 5)]), False)
        self.assertIs(check_key([get(None, 0, 1), put("a", 2, 3)]), True)
        self.assertIs(check_key([put("a", 0, 1), get(None, 2, 3)]), False)
        self.assertIs(check_key([put("", 0, 1), get(None, 2, 3)]), False)  # "" is a value, not missing

    def test_concurrency_and_real_time(self) -> None:
        self.assertIs(check_key([append("a", 0, 3), append("b", 1, 2), get("ba", 4, 5)]), True)
        self.assertIs(check_key([append("a", 0, 3), append("b", 1, 2), get("ab", 4, 5)]), True)
        self.assertIs(check_key([append("a", 0, 1), append("b", 2, 3), get("ba", 4, 5)]), False)
        self.assertIs(check_key([append("a", 0, 1), append("b", 2, 3), get("a", 4, 5)]), False)
        self.assertIs(check_key([put("a", 0, 1), put("b", 2, 5), get("a", 3, 4)]), True)
        self.assertIs(check_key([put("a", 0, 1), put("b", 2, 5), get("b", 3, 4)]), True)

    def test_open_operations(self) -> None:
        self.assertIs(check_key([append("a", 0, 1), append("x", 2, None), get("a", 4, 5)]), True)
        self.assertIs(check_key([append("a", 0, 1), append("x", 2, None), get("ax", 4, 5)]), True)
        self.assertIs(check_key([append("a", 0, 1), append("x", 2, None), get("ax", 4, 5), get("a", 6, 7)]), False)
        self.assertIs(check_key([append("a", 0, 1), get("ax", 2, 3), append("x", 4, None)]), False)
        self.assertIs(check_key([put("a", 0, 1), get("zzz", 2, None)]), True)

    def test_tokens(self) -> None:
        self.assertIs(check_key([append("13,", 0, 1), append("3,", 2, None), get("13,", 4, 5)]), True)
        self.assertIs(check_key([append("13,", 0, 1), append("3,", 2, None), get("13,3,", 4, 5)]), True)
        self.assertIs(check_key([append("13,", 0, 1), get("13,3,", 2, 3), append("3,", 4, None)]), False)

    def test_keys_and_many_open_writes(self) -> None:
        ok = put("1", 0, 1)
        bad = {**get("z", 2, 3), "key": "j"}
        r = check_history([ok, bad])
        self.assertEqual((r["ok"], r["key"]), (False, "j"))
        self.assertTrue(check_history([ok, get("1", 2, 3)])["ok"])
        ops, t, seen = [], 0, ""
        for i in range(300):
            v = f"{i},"
            if i % 3 == 0:
                ops.append(append(v, t, None))
                t += 1
            else:
                ops.append(append(v, t, t + 1))
                t += 2
                seen += v
            if i % 10 == 9:
                ops.append(get(seen, t, t + 1))
                t += 2
        self.assertIs(check_key(ops), True)

    def test_every_key_is_checked(self) -> None:
        # The failing key sorts last, so a checker that stopped early would pass this.
        ops = [{**put(str(i), 0, 1), "key": k} for i, k in enumerate("abcde")]
        ops += [{**get(str(i), 2, 3), "key": k} for i, k in enumerate("abcd")]
        self.assertTrue(check_history(ops)["ok"])
        r = check_history(ops + [{**get("zz", 2, 3), "key": "e"}])
        self.assertEqual((r["ok"], r["key"], r["keys"]), (False, "e", 5))

    def test_an_open_write_of_the_empty_string_can_explain_a_read(self) -> None:
        # Only the open put of "" explains this read. (The prune clause for "" is redundant: "" is
        # in every read's result anyway, so such a write is never pruned as unseen.)
        self.assertIs(check_key([put("a", 0, 1), put("", 2, None), get("", 4, 5)]), True)

    def test_ties_keep_insertion_order(self) -> None:
        # Events at one position stay in the order they were listed, as with the TypeScript's stable
        # sort: put a's return and get's call share position 1, so the get is after the put.
        self.assertIs(check_key([put("a", 0, 1), get(None, 1, 2)]), False)
        self.assertIs(check_key([get(None, 1, 2), put("a", 0, 1)]), True)

    def test_budget(self) -> None:
        self.assertIsNone(check_key([append("a", 0, 9), append("b", 1, 9), get("ab", 10, 11)], budget=1))

    def test_an_unknown_kind_is_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "unknown kind 'delete'"):
            check_key([put("a", 0, 1), op("delete", "", 2, 3)])

    def test_a_history_is_inconclusive_when_a_key_runs_out_of_budget_and_none_fails(self) -> None:
        hard = [dict(o, key="h") for o in (append("a", 0, 9), append("b", 1, 9), get("ab", 10, 11))]
        easy = [dict(o, key="e") for o in (put("x", 0, 1), get("x", 2, 3))]
        r = check_history(hard + easy, budget=1)
        self.assertEqual(r, {"ok": True, "inconclusive": True, "keys": 2, "ops": 5, "open": 0})
        self.assertEqual(check_history(hard + easy)["inconclusive"], False)  # with budget, decided
        unfinished = dict(append("q", 4, None), key="e")  # an open write is counted, and can be left out
        self.assertEqual(check_history(hard + easy + [unfinished]),
                         {"ok": True, "inconclusive": False, "keys": 2, "ops": 6, "open": 1})
        bad = [dict(o, key="z") for o in (put("a", 0, 1), get("b", 2, 3))]
        self.assertEqual(check_history(hard + bad),
                         {"ok": False, "key": "z", "inconclusive": False, "keys": 2, "ops": 5, "open": 0})
        # A budget too small to finish a failing key reports it inconclusive, not ok and not failed:
        # "ok" with "inconclusive" means no failure was found, not that none exists.
        self.assertEqual(check_history(hard + bad, budget=1),
                         {"ok": True, "inconclusive": True, "keys": 2, "ops": 5, "open": 0})


class AgreesWithTypeScript(unittest.TestCase):
    def test_vectors(self) -> None:
        with open(os.path.join(os.path.dirname(__file__), "lin_vectors.json")) as f:
            vectors = json.load(f)
        self.assertEqual(len(vectors), 400)
        for i, v in enumerate(vectors):
            self.assertIs(check_key(v["ops"]), v["verdict"], f"vector {i}")


if __name__ == "__main__":
    unittest.main()
