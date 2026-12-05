"""Seeded PRNG (sfc32, seeded through splitmix32), bit for bit the same as src/rng.ts.

JavaScript does this arithmetic in 32-bit integers; here every value is kept as an unsigned 32-bit
int and masked after each operation that could leave that range.
"""

from __future__ import annotations

import builtins
import math
from typing import Sequence, TypeVar

T = TypeVar("T")
_M = 0xFFFFFFFF


def _imul(a: int, b: int) -> int:
    return (a * b) & _M


class Rng:
    def __init__(self, seed: int) -> None:
        s = int(seed) & _M  # seed | 0, as bits

        def mix() -> int:
            nonlocal s
            s = (s + 0x9E3779B9) & _M
            t = s ^ (s >> 16)
            t = _imul(t, 0x21F0AAAD)
            t ^= t >> 15
            t = _imul(t, 0x735A2D97)
            t ^= t >> 15
            return t

        self._a = mix()
        self._b = mix()
        self._c = mix()
        self._d = mix()
        for _ in range(12):
            self.next_u32()

    def next_u32(self) -> int:
        t = (((self._a + self._b) & _M) + self._d) & _M
        self._d = (self._d + 1) & _M
        self._a = self._b ^ (self._b >> 9)
        self._b = (self._c + ((self._c << 3) & _M)) & _M
        self._c = ((self._c << 21) & _M) | (self._c >> 11)
        self._c = (self._c + t) & _M
        return t

    def float(self) -> float:
        """Uniform in [0, 1)."""
        return self.next_u32() / 0x1_0000_0000

    def int(self, lo: int, hi: int) -> int:
        """Uniform integer in [lo, hi] inclusive."""
        return lo + math.floor(self.float() * (hi - lo + 1))

    def chance(self, p: builtins.float) -> bool:
        return self.float() < p

    def pick(self, items: Sequence[T]) -> T:
        if len(items) == 0:
            raise ValueError("pick from empty list")
        return items[self.int(0, len(items) - 1)]

    def shuffle(self, items: Sequence[T]) -> list[T]:
        out = list(items)
        for i in range(len(out) - 1, 0, -1):
            j = self.int(0, i)
            out[i], out[j] = out[j], out[i]
        return out

    def fork(self) -> "Rng":
        """An independent stream derived from this one."""
        return Rng(self.next_u32())
