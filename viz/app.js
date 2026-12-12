// Raft replay: runs the real simulator in the page. A run is a pure function of its seed and
// options, so showing event k means re-running from the start and halting after event k.
import { profiles, soak } from '../sim/scenario.ts';
import { SimHalt } from '../sim/simulator.ts';

const RAFT_BUGS = [
  'voteTwicePerTerm', 'countStaleVotes', 'commitOldTermEntries', 'skipPrevLogCheck', 'lazySync',
  'forgetVoteOnRestart', 'installStaleSnapshot', 'discardLogOnInstall', 'snapshotWrongTerm',
  'readBeforeTermCommit', 'readWithoutQuorum', 'readStaleAcks',
  'multiServerChange', 'changeBeforeTermCommit', 'snapshotDropsConfig', 'countNonVoterVotes',
  'preVoteElects', 'preVoteBumpsTerm', 'checkQuorumNeverResets',
  'leaseIgnoresDrift', 'leaseFromReply', 'noContactOnStart',
  'transferKeepsLease', 'leaseAfterAbortedTransfer', 'transferBeforeCaughtUp', 'transferWithoutFlag',
  'promoteBeforeCaughtUp', 'countLearnerAcks',
  'followerSkipsApplyWait', 'followerOwnCommit', 'readIdsRestart',
];
const SERVICE_BUGS = ['localReads', 'ackOnPlacement', 'ackByIndex', 'noDedup', 'sessionsNotInSnapshot'];
// Seeds are each bug's first catch in its profile; they move whenever the node, the
// fault mix or the client mix changes behavior. test/viz.test.ts runs every one of them.
// reads: 'log' runs as before ReadIndex (reads as log entries, no leader no-op), where the
// figure 8 and forgotten-vote bugs are found; the no-op all but closes their window.
const EXAMPLES = [
  { label: 'Clean run', seed: 1, profile: 'default', bug: '', reads: 'readIndex' },
  { label: 'Figure 8', seed: 38667, profile: 'sparse', bug: 'commitOldTermEntries', reads: 'log' },
  { label: 'Stale votes', seed: 1285, profile: 'sparse', bug: 'countStaleVotes', reads: 'readIndex' },
  { label: 'Reply before sync', seed: 1, profile: 'default', bug: 'lazySync', reads: 'readIndex' },
  { label: 'Forgotten vote', seed: 22844, profile: 'sparse', bug: 'forgetVoteOnRestart', reads: 'log' },
  { label: 'Snapshot wipes acked entries', seed: 281, profile: 'inflight', bug: 'discardLogOnInstall', reads: 'readIndex' },
  { label: 'Read without quorum', seed: 200, profile: 'sparse', bug: 'readWithoutQuorum', reads: 'readIndex' },
  { label: 'Stale local read', seed: 20, profile: 'sparse', bug: 'localReads', reads: 'readIndex' },
  { label: 'Retry applied twice', seed: 4, profile: 'sparse', bug: 'noDedup', reads: 'readIndex' },
  { label: 'Membership changes', seed: 15, profile: 'membership', bug: '', reads: 'readIndex' },
  { label: 'Two servers at once', seed: 1060, profile: 'membership', bug: 'multiServerChange', reads: 'readIndex' },
  { label: 'Votes from non-voters', seed: 4, profile: 'membership', bug: 'countNonVoterVotes', reads: 'readIndex' },
  { label: 'Pre-votes taken as votes', seed: 2, profile: 'default', bug: 'preVoteElects', reads: 'readIndex' },
  { label: 'Leader never checks quorum', seed: 1, profile: 'default', bug: 'checkQuorumNeverResets', reads: 'readIndex' },
  { label: 'Lease ignores drift', seed: 3778, profile: 'lease', bug: 'leaseIgnoresDrift', reads: 'readIndex' },
  { label: 'Lease back after a transfer', seed: 1057, profile: 'transfer', bug: 'leaseAfterAbortedTransfer', reads: 'readIndex' },
  { label: 'Catching up new servers', seed: 2, profile: 'catchup', bug: '', reads: 'readIndex' },
  { label: 'Follower reads', seed: 1, profile: 'follower', bug: '', reads: 'readIndex' },
  { label: 'Follower serves before applying', seed: 1, profile: 'follower', bug: 'followerSkipsApplyWait', reads: 'readIndex' },
  { label: 'Stale reply across a cut', seed: 2717, profile: 'inflight', bug: 'readStaleAcks', reads: 'readIndex' },
];
const MESSAGE_COLORS = {
  RequestVote: 'var(--m-vote)', RequestVoteReply: 'var(--m-vote-reply)',
  AppendEntries: 'var(--m-append)', AppendEntriesReply: 'var(--m-append-reply)',
  InstallSnapshot: 'var(--m-snap)', InstallSnapshotReply: 'var(--m-snap-reply)',
  TimeoutNow: 'var(--m-timeout)',
  ReadIndex: 'var(--m-read)', ReadIndexReply: 'var(--m-read)',
};
const MARK_KINDS = [
  ['crash', 'Crash', 'var(--bad)'], ['blackout', 'Blackout', 'var(--ink)'], ['restart', 'Restart', 'var(--ok)'],
  ['partition', 'Partition / isolate / cut', 'var(--m-vote)'], ['heal', 'Heal', 'var(--m-append-reply)'],
  ['quiesce', 'Faults stop', 'var(--warn)'], ['reconfigure', 'Config change placed', 'var(--m-snap)'],
  ['transfer', 'Transfer started', 'var(--m-timeout)'], ['catchUp', 'Catch-up started', 'var(--m-snap-reply)'],
];

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c]);
const termColor = (t) => `hsl(${(t * 67) % 360} 55% 48%)`;

let run = null; // { cfg, result, total, marks }
let step = 1;
let playing = false;

// --- Running the simulator ---------------------------------------------------

function optionsFor(cfg, extra = {}) {
  const o = { ...profiles[cfg.profile], traceLog: true, ...extra };
  if (cfg.reads === 'log') Object.assign(o, { reads: 'log', noopOnElection: false });
  if (cfg.bug && SERVICE_BUGS.includes(cfg.bug)) o.serviceBugs = { [cfg.bug]: true };
  else if (cfg.bug) o.plantedBugs = { [cfg.bug]: true };
  return o;
}

function load(cfg) {
  playing = false;
  let full = null;
  const result = soak(cfg.seed, optionsFor(cfg), (s) => (full = s));
  const marks = [];
  full.trace.forEach((line, i) => {
    const text = line.replace(/^\d+ /, '');
    const kind = text.startsWith('nemesis crash') ? 'crash'
      : text.startsWith('nemesis blackout') ? 'blackout'
      : text.startsWith('nemesis restart') ? 'restart'
      : /^nemesis (partition|isolate|cut)/.test(text) ? 'partition'
      : text.startsWith('nemesis heal') ? 'heal'
      : text.startsWith('nemesis reconfigure') && text.includes(' placed ') ? 'reconfigure'
      : /^nemesis transfer \d+ -> \d+$/.test(text) ? 'transfer'
      : / catching up \d+$/.test(text) ? 'catchUp'
      : text === 'quiesce' ? 'quiesce' : null;
    if (kind) marks.push({ step: Math.max(1, full.traceSteps[i]), kind, text: line });
  });
  run = { cfg, result, total: Math.max(1, full.steps), marks };
  $('scrub').max = run.total;
  location.hash = `seed=${cfg.seed}&profile=${cfg.profile}${cfg.bug ? `&bug=${cfg.bug}` : ''}${cfg.reads === 'log' ? '&reads=log' : ''}`;
  drawMarks();
  show(run.result.violationStep ?? 1);
}

function simAt(k) {
  let sim = null;
  try {
    soak(run.cfg.seed, optionsFor(run.cfg, { haltAtStep: k }), (s) => (sim = s));
  } catch (e) {
    if (!(e instanceof SimHalt)) throw e;
  }
  return sim;
}

// --- Drawing -----------------------------------------------------------------

const CENTER = { x: 260, y: 215 };
const RADIUS = 160;
function pos(id, n) {
  const a = -Math.PI / 2 + (2 * Math.PI * id) / n;
  return { x: CENTER.x + RADIUS * Math.cos(a), y: CENTER.y + RADIUS * Math.sin(a) };
}
/** A point on the a->b lane, offset to the right so the two directions get separate lanes. */
function lane(a, b, t) {
  const dx = b.x - a.x, dy = b.y - a.y, len = Math.hypot(dx, dy) || 1;
  const ox = (-dy / len) * 5, oy = (dx / len) * 5;
  const inset = 36 / len; // start and end at the circle edge
  const u = inset + (1 - 2 * inset) * t;
  return { x: a.x + dx * u + ox, y: a.y + dy * u + oy };
}

/**
 * The configuration to draw against: the newest leader's, or else the newest any node holds.
 * Each node has its own view; this is the one a client would meet.
 */
function currentVoters(sim, views) {
  const leaders = views.filter((v) => v.role === 'leader' && sim.isUp(v.id)).sort((a, b) => b.term - a.term);
  const ref = leaders[0] ?? [...views].sort((a, b) => b.configIndex - a.configIndex)[0];
  return ref.voters;
}

function drawCluster(sim) {
  const n = sim.ids.length;
  const views = sim.views();
  const voters = currentVoters(sim, views);
  // A server some live leader is catching up (dissertation 4.2.1), with its round.
  const catching = new Map();
  views.forEach((v, i) => sim.isUp(i) && v.role === 'leader' && v.catchUp && catching.set(v.catchUp.id, v.catchUp.round));
  const parts = [];
  for (const a of sim.ids) {
    for (const b of sim.ids) {
      if (a === b) continue;
      const p = lane(pos(a, n), pos(b, n), 0), q = lane(pos(a, n), pos(b, n), 1);
      const up = sim.network.linkUp(a, b);
      parts.push(`<line x1="${p.x}" y1="${p.y}" x2="${q.x}" y2="${q.y}" stroke="${up ? 'var(--line)' : 'var(--bad)'}"
        stroke-width="${up ? 1 : 1.5}" ${up ? '' : 'stroke-dasharray="4 3"'}><title>${a}→${b} ${up ? 'up' : 'cut'}</title></line>`);
    }
  }
  for (const m of sim.inFlight()) {
    const span = Math.max(1, m.deliverAt - m.sentAt);
    const t = Math.min(1, Math.max(0, (sim.now - m.sentAt) / span));
    const p = lane(pos(m.from, n), pos(m.to, n), t);
    const doomed = !sim.network.linkUp(m.from, m.to) || !sim.isUp(m.to);
    const heartbeat = m.msg.type === 'AppendEntries' && m.msg.entries.length === 0;
    const color = heartbeat ? 'var(--m-heartbeat)' : MESSAGE_COLORS[m.msg.type];
    const r = m.msg.type === 'InstallSnapshot' ? 6 : 4;
    // Pre-votes are drawn hollow: same conversation as a vote, but nothing changes on either side.
    const paint = m.msg.preVote ? `fill="var(--bg)" stroke="${color}" stroke-width="2"` : `fill="${color}"`;
    parts.push(`<circle cx="${p.x}" cy="${p.y}" r="${r}" ${paint} opacity="${doomed ? 0.3 : 0.95}">
      <title>${m.msg.preVote ? 'pre-vote ' : ''}${esc(m.msg.type)} ${m.from}→${m.to}, sent ${m.sentAt}ms, due ${m.deliverAt}ms${doomed ? ' (will be lost)' : ''}</title></circle>`);
  }
  for (const v of views) {
    const c = pos(v.id, n);
    const up = sim.isUp(v.id);
    const fill = !up ? 'var(--down)' : v.role === 'leader' ? 'var(--leader)' : v.role === 'candidate' ? 'var(--candidate)' : 'var(--follower)';
    parts.push(`<g opacity="${up ? 1 : 0.5}">
      <circle cx="${c.x}" cy="${c.y}" r="32" fill="${voters.includes(v.id) ? fill : 'var(--bg)'}" stroke="var(--ink)" stroke-width="${v.role === 'leader' && up ? 3 : 1}"
        ${up && voters.includes(v.id) ? '' : 'stroke-dasharray="5 4"'}/>
      <text x="${c.x}" y="${c.y - 4}" text-anchor="middle" font-weight="700" font-size="15" fill="var(--ink)">n${v.id}</text>
      <text x="${c.x}" y="${c.y + 13}" text-anchor="middle" font-size="12" fill="var(--ink)">${up ? `T${v.term}` : 'down'}${sim.clockRate[v.id] !== 1 ? `<title>clock runs at ${sim.clockRate[v.id].toFixed(2)} × real time</title>` : ''}</text>
      ${sim.clockRate[v.id] !== 1 ? `<text x="${c.x}" y="${c.y + 26}" text-anchor="middle" font-size="9" fill="var(--ink)" opacity="0.7">×${sim.clockRate[v.id].toFixed(2)}</text>` : ''}
      <text x="${c.x}" y="${c.y + 50}" text-anchor="middle" font-size="11" fill="var(--muted)">${!voters.includes(v.id) ? (catching.has(v.id) ? `catching up · round ${catching.get(v.id)}` : 'not a voter') : up ? `${v.preVoting ? 'pre-voting' : v.role}${v.transferTarget !== null ? ` → ${v.transferTarget}` : ''}${up && sim.nodes[v.id].holdsLease() ? ' · lease' : ''} · commit ${v.commitIndex}` : `was ${v.role}, T${v.term}`}</text>
    </g>`);
  }
  $('cluster').innerHTML = parts.join('');
}

function drawLogs(sim) {
  const views = sim.views();
  const hi = Math.max(1, ...views.map((v) => v.lastLogIndex));
  // As many 15px cells as fit beside the 62px node labels, newest at the right.
  const width = Math.max(10, Math.floor(($('logs').clientWidth - 62) / 15));
  const lo = Math.max(1, hi - width + 1);
  const ruler = [];
  for (let i = lo; i <= hi; i++) ruler.push(`<span>${i % 10 === 0 ? i : ''}</span>`);
  const rows = views.map((v) => {
    const log = sim.nodes[v.id].logEntries();
    const cells = [];
    for (let i = lo; i <= hi; i++) {
      if (i <= v.snapshotIndex) {
        cells.push(`<div class="cell snap" title="index ${i}: in n${v.id}'s snapshot (through ${v.snapshotIndex})"></div>`);
        continue;
      }
      const e = log[i - v.snapshotIndex - 1];
      if (!e) { cells.push('<div class="cell empty"></div>'); continue; }
      const config = e.command && Array.isArray(e.command.config);
      const cmd = e.command === null ? 'no-op (new leader)' : config ? `configuration {${e.command.config.join(',')}}`
        : typeof e.command === 'object' ? `${e.command.op} ${e.command.key} ${e.command.value}` : '';
      const committed = i <= v.commitIndex;
      cells.push(`<div class="cell${committed ? '' : ' open'}${config ? ' cfg' : ''}" style="background:${termColor(e.term)}"
        title="index ${i}, term ${e.term}${committed ? ', committed' : ', not committed'}: ${esc(cmd)}">${e.term % 100}</div>`);
    }
    if (v.lastLogIndex < lo) {
      cells.length = 0;
      cells.push(`<div class="cell empty" style="grid-column: span 12; color: var(--muted); text-align: left">← log ends at ${v.lastLogIndex}</div>`);
    }
    const up = sim.isUp(v.id);
    return `<div class="logrow"><span class="who" style="opacity:${up ? 1 : 0.5}">n${v.id} ${v.role === 'leader' ? '★' : ''}${up ? '' : ' ✕'}</span>
      <div class="cells">${cells.join('')}</div></div>`;
  });
  $('logs').innerHTML = `<div class="ruler">${ruler.join('')}</div>${rows.join('')}`;
}

function drawTrace(sim) {
  const lines = sim.trace ?? [];
  const steps = sim.traceSteps ?? [];
  const from = Math.max(0, lines.length - 16);
  const out = [];
  for (let i = from; i < lines.length; i++) {
    const text = lines[i].length > 220 ? `${lines[i].slice(0, 220)}…` : lines[i];
    out.push(`<div class="${steps[i] === step ? 'now' : ''}">${esc(text)}</div>`);
  }
  $('trace').innerHTML = out.join('');
  $('trace').scrollTop = $('trace').scrollHeight;
}

function drawStatus(sim) {
  const r = run.result;
  const v = $('verdict');
  if (r.violation) {
    const at = r.violationStep;
    v.className = 'verdict bad';
    v.innerHTML = `${esc(r.violation)}${at ? `<button id="jump">Jump to event ${at}</button>` : ''}`;
    if (at) $('jump').onclick = () => show(at);
  } else if (!r.settled) {
    v.className = 'verdict warn';
    v.textContent = 'No invariant broke, but the cluster did not settle after the faults stopped.';
  } else {
    v.className = 'verdict ok';
    v.textContent = `Every invariant held, replicas converged and the client history is linearizable (${r.clientOps} operations).`;
  }
  const leaders = sim.leaders();
  $('stats').innerHTML = [
    ['time', `${sim.now} ms`], ['event', `${step} / ${run.total}`],
    ['leader', leaders.length ? leaders.map((l) => `n${l}`).join(', ') : 'none'],
    ['voters', `{${currentVoters(sim, sim.views()).join(',')}}`],
    ['messages in flight', sim.inFlight().length], ['network', sim.network.describe()],
  ].map(([k, val]) => `<span>${k} <b>${esc(val)}</b></span>`).join('');
  $('pos').textContent = `event ${step} of ${run.total} · ${sim.now} ms`;
}

function drawMarks() {
  const html = run.marks.map((m) => {
    const color = MARK_KINDS.find(([k]) => k === m.kind)?.[2] ?? 'var(--muted)';
    return `<div class="mark" data-step="${m.step}" style="left:${(100 * (m.step - 1)) / Math.max(1, run.total - 1)}%;background:${color}" title="${esc(m.text)}"></div>`;
  });
  if (run.result.violationStep) {
    html.push(`<div class="mark violation" data-step="${run.result.violationStep}" style="left:100%" title="${esc(run.result.violation)}"></div>`);
  }
  $('marks').innerHTML = html.join('');
}

function show(k) {
  if (!run) return;
  step = Math.min(run.total, Math.max(1, Math.round(k)));
  $('scrub').value = step;
  const sim = simAt(step);
  drawCluster(sim);
  drawLogs(sim);
  drawTrace(sim);
  drawStatus(sim);
}

// --- Controls ----------------------------------------------------------------

function readForm() {
  return { seed: Math.max(1, Number($('seed').value) || 1), profile: $('profile').value, bug: $('bug').value, reads: $('reads').value };
}
function writeForm(cfg) {
  $('seed').value = cfg.seed;
  $('profile').value = cfg.profile;
  $('bug').value = cfg.bug;
  $('reads').value = cfg.reads;
}
function fromHash() {
  const h = new URLSearchParams(location.hash.slice(1));
  const profile = h.get('profile') in profiles ? h.get('profile') : 'default';
  const bug = [...RAFT_BUGS, ...SERVICE_BUGS].includes(h.get('bug')) ? h.get('bug') : '';
  const reads = h.get('reads') === 'log' ? 'log' : 'readIndex';
  return { seed: Math.max(1, Number(h.get('seed')) || 1), profile, bug, reads };
}

function setPlaying(on) {
  playing = on && run !== null && step < run.total;
  $('play').textContent = playing ? '❚❚ Pause' : '▶ Play';
  if (playing) {
    let last = performance.now();
    let carry = 0;
    const tick = (now) => {
      if (!playing) return;
      carry += ((now - last) / 1000) * Number($('speed').value);
      last = now;
      if (carry >= 1) {
        const n = Math.floor(carry);
        carry -= n;
        show(step + n);
        if (step >= run.total) return setPlaying(false);
      }
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }
}

function init() {
  $('profile').innerHTML = Object.keys(profiles).map((p) => `<option>${p}</option>`).join('');
  $('bug').innerHTML = `<option value="">none</option>
    <optgroup label="Raft node">${RAFT_BUGS.map((b) => `<option>${b}</option>`).join('')}</optgroup>
    <optgroup label="Client-facing service">${SERVICE_BUGS.map((b) => `<option>${b}</option>`).join('')}</optgroup>`;
  $('examples').innerHTML = EXAMPLES.map((e, i) => `<button data-i="${i}">${esc(e.label)}</button>`).join('');
  $('examples').onclick = (ev) => {
    const i = ev.target.dataset?.i;
    if (i === undefined) return;
    writeForm(EXAMPLES[i]);
    load(EXAMPLES[i]);
  };
  $('legend').innerHTML = [
    ['var(--leader)', 'leader'], ['var(--candidate)', 'candidate'], ['var(--follower)', 'follower'],
    ['var(--m-vote)', 'RequestVote'], ['var(--m-append)', 'AppendEntries'], ['var(--m-heartbeat)', 'heartbeat'],
    ['var(--m-append-reply)', 'reply'], ['var(--m-snap)', 'InstallSnapshot'], ['var(--m-timeout)', 'TimeoutNow'],
    ['var(--m-read)', 'ReadIndex'],
  ].map(([c, t]) => `<span><i style="background:${c}"></i>${t}</span>`).join('') +
    '<span>hollow dot: pre-vote · faded dot: will be lost · red dashed lane: link cut in that direction · hatched log cells: in the snapshot</span>';
  $('markLegend').innerHTML = MARK_KINDS.map(([, t, c]) => `<span><i style="background:${c}"></i>${t}</span>`).join('') +
    '<span><i style="background:var(--bad);border-radius:0"></i>invariant violation</span>';
  $('marks').onclick = (ev) => ev.target.dataset?.step && show(Number(ev.target.dataset.step));
  $('load').onclick = () => load(readForm());
  $('scrub').oninput = () => show(Number($('scrub').value));
  $('first').onclick = () => show(1);
  $('back').onclick = () => show(step - 1);
  $('fwd').onclick = () => show(step + 1);
  $('play').onclick = () => setPlaying(!playing);
  document.addEventListener('keydown', (ev) => {
    if (ev.target instanceof HTMLInputElement && ev.target.type !== 'range') return;
    if (ev.target instanceof HTMLSelectElement) return;
    const by = ev.shiftKey ? 50 : 1;
    if (ev.key === 'ArrowRight') { show(step + by); ev.preventDefault(); }
    else if (ev.key === 'ArrowLeft') { show(step - by); ev.preventDefault(); }
    else if (ev.key === 'Home') { show(1); ev.preventDefault(); }
    else if (ev.key === ' ') { setPlaying(!playing); ev.preventDefault(); }
  });
  const cfg = fromHash();
  writeForm(cfg);
  load(cfg);
  // A pasted or edited link: load the run it names, unless it is the one already showing.
  window.addEventListener('hashchange', () => {
    const next = fromHash();
    if (run && next.seed === run.cfg.seed && next.profile === run.cfg.profile && next.bug === run.cfg.bug) return;
    writeForm(next);
    load(next);
  });
}

try {
  init();
} catch (e) {
  document.querySelector('main').innerHTML = `<p class="err">${esc(e.stack ?? e)}</p>`;
  throw e;
}
