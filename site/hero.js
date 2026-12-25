// Plays window.RUN, a part of a real run of the simulator (scripts/build-site.ts makes it): servers, and the messages between them.
{
  const { from, to, frames, messages, story } = window.RUN;
  const svg = document.getElementById('ring');
  const say = document.getElementById('say');
  const button = document.getElementById('play');
  const n = frames[0].role.length;
  const at = (i) => { const a = -Math.PI / 2 + (2 * Math.PI * i) / n; return [280 + 178 * Math.cos(a), 206 + 162 * Math.sin(a)]; };
  const SLOW = 9; // ms on the wall for each of the run's
  let now = from, last = 0, playing = false;

  const latest = (list, t) => { let found = list[0]; for (const x of list) { if (x.t > t) break; found = x; } return found; };

  function draw() {
    const f = latest(frames, now);
    const out = [];
    for (let a = 0; a < n; a++) for (let b = a + 1; b < n; b++) {
      const [p, q] = [at(a), at(b)];
      out.push(`<line x1="${p[0]}" y1="${p[1]}" x2="${q[0]}" y2="${q[1]}" stroke="#191917" stroke-opacity=".17"/>`);
    }
    for (const [a, b, sent, due, kind] of messages) {
      if (sent > now || due < now) continue;
      const [p, q] = [at(a), at(b)], u = due > sent ? (now - sent) / (due - sent) : 1;
      const x = p[0] + (q[0] - p[0]) * u, y = p[1] + (q[1] - p[1]) * u;
      out.push(kind === 'vote' ? `<circle cx="${x}" cy="${y}" r="7" fill="#fff" stroke="#191917" stroke-width="2.5"/>`
        : `<circle cx="${x}" cy="${y}" r="${kind === 'entries' ? 7 : 3.5}" fill="${kind === 'entries' ? '#176a40' : '#191917'}"/>`);
    }
    for (let i = 0; i < n; i++) {
      const [x, y] = at(i), role = f.role[i], up = role !== 'down', leads = role === 'leader';
      out.push(`<circle cx="${x}" cy="${y}" r="42" fill="${leads ? '#176a40' : up ? '#fff' : '#f5c13d'}" stroke="${up ? '#191917' : '#c8382e'}"
        stroke-width="${leads ? 4 : 2.5}" ${up ? '' : 'stroke-dasharray="7 6"'}/>
        <text x="${x}" y="${y - 1}" text-anchor="middle" font-size="19" font-weight="800" fill="${leads ? '#fff' : '#191917'}">${i}</text>
        <text x="${x}" y="${y + 17}" text-anchor="middle" class="small" fill="${leads ? '#fff' : up ? '#191917' : '#7d1710'}">${up ? leads ? 'leader' : role === 'candidate' ? 'asks' : `log ${f.last[i]}` : 'down'}</text>`);
    }
    svg.innerHTML = out.join('');
    const text = latest(story, now).text;
    if (say.textContent !== text) say.textContent = text;
  }
  function tick(wall) {
    if (!playing) return;
    now += Math.min(60, wall - last) / SLOW;
    last = wall;
    if (now >= to) now = from;
    draw();
    requestAnimationFrame(tick);
  }
  function set(on) {
    playing = on;
    button.textContent = on ? 'Pause' : 'Play';
    if (on) { last = performance.now(); requestAnimationFrame(tick); }
  }
  button.onclick = () => set(!playing);
  if (matchMedia('(prefers-reduced-motion: reduce)').matches) { now = story[1].t + 1; draw(); set(false); } else { draw(); set(true); }
}
