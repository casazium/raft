import json
import unittest

from raft_kv.jsjson import dumps, number


class JsJsonTest(unittest.TestCase):
    def test_numbers_as_javascript_writes_them(self) -> None:
        # Each expected string is what String(x) gives in JavaScript.
        cases = [
            (150.0, "150"), (-0.0, "0"), (0.001, "0.001"), (0.000001, "0.000001"), (1e-7, "1e-7"),
            (1.5e-7, "1.5e-7"), (123.456, "123.456"), (1e20, "100000000000000000000"), (1e21, "1e+21"),
            (2.5e25, "2.5e+25"), (5e-324, "5e-324"), (1.7976931348623157e308, "1.7976931348623157e+308"),
            (0.1 + 0.2, "0.30000000000000004"), (12, "12"), (-3.5, "-3.5"),
        ]
        for x, want in cases:
            self.assertEqual(number(x), want, x)

    def test_refuses_what_json_cannot_hold(self) -> None:
        for x in (float("inf"), float("nan")):
            with self.assertRaises(ValueError):
                number(x)
        with self.assertRaisesRegex(TypeError, "bool is not a number"):
            number(True)
        for v in (object(), {1, 2}, b"x", [object()]):
            with self.assertRaisesRegex(TypeError, "cannot encode"):
                dumps(v)

    def test_structures_keep_key_order_and_have_no_spaces(self) -> None:
        v = {"b": 1.0, "a": [None, True, "x\né"], "c": {}}
        self.assertEqual(dumps(v), '{"b":1,"a":[null,true,"x\\né"],"c":{}}')
        self.assertEqual(json.loads(dumps(v)), v)


if __name__ == "__main__":
    unittest.main()
