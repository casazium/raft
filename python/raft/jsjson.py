"""JSON exactly as JavaScript's JSON.stringify writes it, with no spaces.

The differences from Python's json.dumps that matter here are numbers: JavaScript writes an
integral double without ".0" (150, not 150.0), and uses exponent form from 1e21 up and below
1e-6, where Python's repr does from 1e16 and below 1e-4, padding negative exponents (1e-05).
Keys keep insertion order in both. Strings: both escape the same characters when Python is told
not to escape non-ASCII.
"""

from __future__ import annotations

import json
import math
from typing import Any


def number(x: float | int) -> str:
    """ECMAScript Number::toString for a finite number."""
    if isinstance(x, bool):
        raise TypeError("bool is not a number here")
    if isinstance(x, int):
        return str(x)
    if not math.isfinite(x):
        raise ValueError(f"non-finite number {x}")
    if x == 0:
        return "0"  # also -0
    if x < 0:
        return "-" + number(-x)
    # Shortest round-trip digits, as both languages choose them.
    r = repr(x)
    if "e" in r:
        mant, exp = r.split("e")
        e = int(exp)
    else:
        mant, e = r, 0
    if "." in mant:
        ip, fp = mant.split(".")
    else:
        ip, fp = mant, ""
    digits = (ip + fp).lstrip("0")
    # value = 0.digits * 10^n
    lead_zeros = len(ip + fp) - len((ip + fp).lstrip("0"))
    n = len(ip) + e - lead_zeros
    digits = digits.rstrip("0") or "0"
    k = len(digits)
    if k <= n <= 21:
        return digits + "0" * (n - k)
    if 0 < n <= 21:
        return digits[:n] + "." + digits[n:]
    if -6 < n <= 0:
        return "0." + "0" * (-n) + digits
    exp_s = n - 1
    sign = "+" if exp_s >= 0 else "-"
    m = digits if k == 1 else digits[0] + "." + digits[1:]
    return f"{m}e{sign}{abs(exp_s)}"


def dumps(v: Any) -> str:
    """JSON.stringify(v), exactly."""
    out: list[str] = []
    _enc(v, out)
    return "".join(out)


def _enc(v: Any, out: list[str]) -> None:
    if v is None:
        out.append("null")
    elif v is True:
        out.append("true")
    elif v is False:
        out.append("false")
    elif isinstance(v, (int, float)):
        out.append(number(v))
    elif isinstance(v, str):
        out.append(json.dumps(v, ensure_ascii=False))
    elif isinstance(v, (list, tuple)):
        out.append("[")
        for i, x in enumerate(v):
            if i:
                out.append(",")
            _enc(x, out)
        out.append("]")
    elif isinstance(v, dict):
        out.append("{")
        first = True
        for k, x in v.items():
            if not first:
                out.append(",")
            first = False
            out.append(json.dumps(str(k), ensure_ascii=False))
            out.append(":")
            _enc(x, out)
        out.append("}")
    else:
        raise TypeError(f"cannot encode {type(v).__name__}")


def fast_dumps(v: Any) -> str:
    """json.dumps, which agrees with dumps() unless a float is involved."""
    return json.dumps(v, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
