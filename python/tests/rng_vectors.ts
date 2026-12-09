// Writes rng_vectors.json: node python/tests/rng_vectors.ts > python/tests/rng_vectors.json
import { Rng } from '../../src/rng.ts';
const out: unknown[] = [];
for (const seed of [0, 1, 42, -5, 2 ** 31, 2 ** 32 + 7, 123456789]) {
  const r = new Rng(seed);
  const u = Array.from({ length: 8 }, () => r.nextU32());
  const f = Array.from({ length: 4 }, () => r.float());
  const i = Array.from({ length: 4 }, () => r.int(150, 300));
  const sh = r.shuffle([1, 2, 3, 4, 5, 6]);
  const fk = r.fork();
  const forkU32 = [fk.nextU32(), fk.nextU32()];
  // After the fields above, so adding these left those values as they were.
  const chance = [0, 0.25, 0.5, 0.75, 1].map((p) => r.chance(p));
  const pick = [r.pick(['only']), ...Array.from({ length: 6 }, () => r.pick(['a', 'b', 'c', 'd', 'e']))];
  out.push({ seed, u32: u, float: f, int: i, shuffle: sh, forkU32, chance, pick });
}
console.log(JSON.stringify(out));
