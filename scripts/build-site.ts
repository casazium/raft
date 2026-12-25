// Build the project's site, site/dist: a landing page, the guides (rendered from python/*.md, the one copy there is)
// and the visualizer. Static files with relative links, so it works from any folder of any host. It publishes nothing.
// Usage: node --no-warnings scripts/build-site.ts [--out site/dist]
import { execFileSync } from 'node:child_process';
import { cpSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { profiles, soak } from '../sim/scenario.ts';
import { SimHalt, type Simulator } from '../sim/simulator.ts';
import { escapeHtml, render, slug } from './markdown.ts';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const { values } = parseArgs({ options: { out: { type: 'string', default: 'site/dist' } } });
const out = resolve(root, values.out);
const read = (file: string): string => readFileSync(resolve(root, file), 'utf8');
const REPO = 'https://github.com/casazium/raft';

const DOCS = [
  { file: 'README.md', path: 'guide', name: 'Guide', about: 'How to use raft_kv: the server, the client, TLS, quotas, administration, backups, metrics and logs.' },
  { file: 'OPERATIONS.md', path: 'operations', name: 'Operations', about: 'How to run a raft_kv cluster, with every file and command.' },
  { file: 'THREAT_MODEL.md', path: 'security', name: 'Threat model', about: 'What a raft_kv cluster defends against, and what it does not.' },
  { file: 'CHANGELOG.md', path: 'changelog', name: 'Changelog', about: 'What changes for whoever runs or calls raft_kv.' },
];

/** casazium.com's own icon, in the three forms that it has it in. */
const ICONS = ['favicon.ico', 'favicon.svg', 'apple-touch-icon.png'];
const icons = (up: string): string => `<link rel="icon" href="${up}favicon.ico" sizes="32x32">
<link rel="icon" href="${up}favicon.svg" type="image/svg+xml">
<link rel="apple-touch-icon" href="${up}apple-touch-icon.png">`;

const brand = (up: string): string => `<span class="brand"><a href="${up || './'}">Raft</a> <a href="https://casazium.com/">by Casazium</a></span>`;

/** The bar and the footer of a page whose links go `up` to the first one. */
function shell(here: string, up: string, body: string): string {
  const links = [...DOCS.map((d) => [d.path, d.name]), ['demo', 'Live demo']] as [string, string][];
  return `<nav class="top" aria-label="Site">${brand(up)}${links.map(([p, n]) => `<a href="${up}${p}/"${p === here ? ' aria-current="page"' : ''}>${n}</a>`).join('')}<a href="${REPO}">GitHub</a></nav>
${body}
<footer class="foot">${brand(up)}<div><a href="${REPO}">Source on GitHub</a><a href="${REPO}/issues">Report a problem</a></div><small>MIT licence</small></footer>`;
}

function page(title: string, about: string, here: string, body: string, up = here ? '../' : ''): string {
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escapeHtml(title)}</title>
<meta name="description" content="${escapeHtml(about)}">
${icons(up)}
<link rel="stylesheet" href="${up}shell.css">
<link rel="stylesheet" href="${up}style.css">
</head>
<body>
<a class="skip" href="#main">To the text</a>
${shell(here, up, body)}
</body>
</html>
`;
}

function write(file: string, text: string): void {
  const path = resolve(out, file);
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, text);
}

// --- The guides ----------------------------------------------------------------

/** Where the name of a file of the repository links to. `after` is what the text goes on with: README.md, "Upgrading" is a section. */
function link(code: string, after: string): string | undefined {
  const doc = DOCS.find((d) => d.file === code);
  const named = after.match(/^,\s+"([^"]+)"/)?.[1]?.replace(/\s+/g, ' ');
  if (doc) return `../${doc.path}/${named === undefined ? '' : `#${slug(named)}`}`; // test/site.test.ts checks that it is there
  return /^(DECISIONS|PRODUCTION_PLAN|PYTHON_PORT)\.md$/.test(code) ? `${REPO}/blob/main/${code}` : undefined;
}

const sources = new Map(DOCS.map((d) => [d.file, read(`python/${d.file}`).replace(/^\[!\[CI\].*\n/m, '')]));
for (const d of DOCS) {
  const { html, headings } = render(sources.get(d.file) as string, { code: link });
  const contents = headings.filter((h) => h.level === 2).map((h) => `<a href="#${h.id}">${escapeHtml(h.text)}</a>`).join('');
  write(`${d.path}/index.html`, page(`${d.name} · Raft`, d.about, d.path,
    `<div class="doc"><nav aria-label="On this page">${contents}</nav><main class="text" id="main">${html}</main></div>`));
}

// --- The run on the first page -------------------------------------------------

/** From before the first crash, which is of the leader, to after its return: what each server was, and each message, by the run's clock. */
function sceneOf(seed: number, until: number): object {
  const at = (k: number): Simulator => {
    let sim: Simulator | null = null;
    try {
      soak(seed, { ...profiles.default, haltAtStep: k }, (s) => (sim = s));
    } catch (e) {
      if (!(e instanceof SimHalt)) throw e;
    }
    return sim as unknown as Simulator;
  };
  const frames: { t: number; role: string[]; last: number[] }[] = [];
  const messages = new Map<string, unknown[]>();
  for (let k = 1; ; k++) {
    const sim = at(k);
    if (sim.now > until) break;
    const views = sim.views();
    const f = { t: sim.now, role: views.map((v) => (sim.isUp(v.id) ? v.role : 'down')), last: views.map((v) => v.lastLogIndex) };
    const before = frames.at(-1);
    if (!before || JSON.stringify([before.role, before.last]) !== JSON.stringify([f.role, f.last])) frames.push(f);
    for (const m of sim.inFlight()) {
      const kind = /Vote/.test(m.msg.type) ? 'vote' : m.msg.type === 'AppendEntries' && m.msg.entries.length > 0 ? 'entries' : 'other';
      messages.set([m.from, m.to, m.sentAt, m.deliverAt, m.msg.type].join(), [m.from, m.to, m.sentAt, m.deliverAt, kind]);
    }
  }
  const down = frames.findIndex((f) => f.role.includes('down'));
  const crashed = frames[down]?.role.indexOf('down') ?? -1;
  const next = frames.findIndex((f, i) => i > down && f.role.includes('leader'));
  const back = frames.findIndex((f, i) => i > next && f.role[crashed] !== 'down');
  if (down < 1 || next < 0 || back < 0 || frames[down - 1]?.role[crashed] !== 'leader') throw new Error(`seed ${seed} no longer has its leader crash, another elected and the first return: choose another`);
  const from = (frames[down] as { t: number }).t - 170;
  const time = (i: number): number => (frames[i] as { t: number }).t;
  return {
    from, to: until, frames: frames.filter((f, i) => (frames[i + 1]?.t ?? until) >= from), messages: [...messages.values()].filter((m) => (m[3] as number) >= from),
    story: [
      { t: from, text: `Server ${crashed} leads, and sends each entry to the others` },
      { t: time(down), text: `Server ${crashed} crashes. Nobody leads, and the others wait` },
      { t: time(next), text: `Server ${frames[next]?.role.indexOf('leader')} has a majority's votes, and leads` },
      { t: time(back), text: `Server ${crashed} is back, and is sent what it missed` },
    ],
  };
}

const SEED = 28;
const scene = sceneOf(SEED, 1950);

// --- The first page ------------------------------------------------------------

/** The visualizer's own examples, so that a seed that moves there moves here. */
const app = read('viz/app.js');
function run(label: string, text: string): string {
  const m = app.match(new RegExp(`\\{ label: '${label}', seed: (\\d+), profile: '(\\w+)', bug: '(\\w*)', reads: '(\\w+)' \\}`));
  if (!m) throw new Error(`viz/app.js has no example '${label}'`);
  const [, seed, profile, bug, reads] = m;
  return `<li><a href="demo/#seed=${seed}&amp;profile=${profile}${bug ? `&amp;bug=${bug}` : ''}${reads === 'log' ? '&amp;reads=log' : ''}">${label}</a><span>${text}</span></li>`;
}
const example = (sources.get('README.md') as string).match(/```python\n(from raft_kv\.server import Server\n[\s\S]*?)```/)?.[1];
const version = read('python/raft_kv/version.py').match(/^__version__ = "([^"]+)"/m)?.[1];
if (!example || !version) throw new Error('python/README.md has no server example, or raft_kv no version');
const parts: Record<string, string> = {
  EXAMPLE: `<pre><code>${escapeHtml(example)}</code></pre>`,
  VERSION: version,
  RUNS: [
    run('Clean run', 'Crashes, cuts and lost messages, and every rule holds'),
    run('Reply before sync', 'A server answers before its disk has the entry, and loses it with the power'),
    run('Read without quorum', 'A leader answers a read without asking whether it still leads'),
    run('Retry applied twice', 'A command that a client sends twice is applied twice, which its history shows at the end'),
  ].join(''),
  HERO: `<script>window.RUN = ${JSON.stringify(scene)};\n${read('site/hero.js')}</script>`,
};
write('index.html', page('Raft for Python', 'raft_kv: a Raft server and client for Python. Your state machine, replicated on three or five machines.', '',
  read('site/index.html').replace(/<!--(\w+)-->/g, (whole, name: string) => parts[name] ?? whole)));

// --- The demo, and the rest ----------------------------------------------------

execFileSync(process.execPath, ['--no-warnings', resolve(root, 'scripts/build-viz.ts'), '--out', resolve(out, 'demo/index.html')], { stdio: 'pipe' });
// Its own page follows the reader's theme (npm run viz); the site has one.
let demo = readFileSync(resolve(out, 'demo/index.html'), 'utf8');
for (const [from, to] of [
  ['<html lang="en">', '<html lang="en" data-theme="light">'],
  ['</style>\n</head>\n<body>\n<header>', `</style>\n${icons('../')}\n<link rel="stylesheet" href="../shell.css">\n<link rel="stylesheet" href="../demo.css">\n</head>\n<body>\n<!--SITE-->\n<header>`],
] as const) {
  if (demo.split(from).length !== 2) throw new Error(`viz/index.html no longer has ${JSON.stringify(from)} once`);
  demo = demo.replace(from, () => to);
}
const [top = '', foot = ''] = shell('demo', '../', '<!--SITE-->').split('\n<!--SITE-->\n');
write('demo/index.html', demo.replace('<!--SITE-->', () => top).replace(/<\/body>\s*<\/html>\s*$/, () => `${foot}\n</body>\n</html>\n`));
for (const f of ['shell.css', 'style.css', 'demo.css']) write(f, read(`site/${f}`));
for (const f of ICONS) cpSync(resolve(root, 'site', f), resolve(out, f));
cpSync(resolve(root, 'site/fonts'), resolve(out, 'fonts'), { recursive: true });
write('404.html', page('Not found · Raft', 'There is no such page.', '',
  '<main class="band wrong" id="main"><h1>There is no such page</h1><p class="lead">The address may be mistyped, or the page may have moved.</p><div class="go"><a href="/">Go to the first page</a></div></main>', '/'));
console.log(`wrote ${relative(process.cwd(), out) || '.'}`);
