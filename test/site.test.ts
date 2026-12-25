// The site (scripts/build-site.ts) and the Markdown it is made from (scripts/markdown.ts).
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { after, before, test } from 'node:test';
import { Script } from 'node:vm';
import { render, slug } from '../scripts/markdown.ts';

const html = (s: string): string => render(s).html;

test('what is written in a line', () => {
  assert.equal(html('a **b `c**d` e** *f* g_h_i'), '<p>a <strong>b <code>c**d</code> e</strong> <em>f</em> g_h_i</p>');
  assert.equal(html('``a `b` c``, `` ` ``, `<x> & "y"`'), '<p><code>a `b` c</code>, <code>`</code>, <code>&lt;x&gt; &amp; &quot;y&quot;</code></p>');
  assert.equal(html('[a `b`](https://x.y/z?q=1&r=2)'), '<p><a href="https://x.y/z?q=1&amp;r=2">a <code>b</code></a></p>');
  assert.equal(html('[![CI](https://a/b.svg)](https://c)'), '<p><a href="https://c"><img src="https://a/b.svg" alt="CI"></a></p>');
  assert.equal(html('\\*a\\* 2 * 3 * 4, **open, `open, a[1](b c)'), '<p>*a* 2 * 3 * 4, **open, `open, a[1](b c)</p>');
});

test('nothing in the text becomes markup, or a link that runs', () => {
  assert.equal(html('<script>x</script> <img src=x onerror=y>'), '<p>&lt;script&gt;x&lt;/script&gt; &lt;img src=x onerror=y&gt;</p>');
  assert.doesNotMatch(html('[x](javascript:alert(1)) [y](JavaScript:z) [z](data:text/html,x)'), /<a /);
  for (const to of ['\x01javascript:x', 'java\x00script:x', 'vbscript:x', 'file:///x', 'blob:x']) assert.doesNotMatch(html(`[x](${to})`), /<a /, JSON.stringify(to));
  assert.equal(html('[x](a"b)'), '<p><a href="a&quot;b">x</a></p>');
});

test('headings have the ids that GitHub gives them', () => {
  const r = render('# A `b_c`: d, e\n## Same\ntext\n## Same\n#not one');
  assert.deepEqual(r.headings.map((h) => [h.level, h.id, h.text]), [[1, 'a-b_c-d-e', 'A b_c: d, e'], [2, 'same', 'Same'], [2, 'same-1', 'Same']]);
  assert.equal(slug('TLS and who is who'), 'tls-and-who-is-who');
  assert.match(r.html, /<p>#not one<\/p>$/);
});

test('fences keep what is in them, and one that never ends is an error', () => {
  assert.equal(html('```sh\n# a <b>\n\n- c\n```\nd'), '<pre data-lang="sh"><code># a &lt;b&gt;\n\n- c\n</code></pre>\n<p>d</p>');
  assert.equal(html('````\n```\n````'), '<pre><code>```\n</code></pre>');
  assert.throws(() => html('```\na'), /never ends/);
});

test('lists: nested, over several lines, with a fence inside, and what ends them', () => {
  assert.equal(html('- a\n  b\n  - c\n- d'), '<ul><li>a\nb\n<ul><li>c</li></ul></li><li>d</li></ul>');
  assert.equal(html('1. a\n   ```sh\n   x\n\n   y\n   ```\n2. b'), '<ol><li>a\n<pre data-lang="sh"><code>x\n\ny\n</code></pre></li><li>b</li></ol>');
  assert.equal(html('3. a\n\n   b\n\nc'), '<ol start="3"><li><p>a</p>\n<p>b</p></li></ol>\n<p>c</p>');
  assert.equal(html('- a\n\n1. b'), '<ul><li>a</li></ul>\n<ol><li>b</li></ol>');
  assert.equal(html('in\n2. the text'), '<p>in\n2. the text</p>', 'a line that happens to begin with a number');
  assert.equal(html('- a\nlazy\n## H'), '<ul><li>a\nlazy</li></ul>\n<h2 id="h">H</h2>');
});

test('tables: pipes in code and behind a backslash, short rows, and no heads', () => {
  assert.equal(html('| a | b |\n|---|:-:|\n| `x|y` | 1\\|2 |\n| z |'),
    '<div class="scroll" tabindex="0"><table><thead><tr><th>a</th><th>b</th></tr></thead><tbody><tr><td><code>x|y</code></td><td>1|2</td></tr><tr><td>z</td><td></td></tr></tbody></table></div>');
  assert.doesNotMatch(html('| | |\n|---|---|\n| a | b |'), /thead/);
  assert.equal(html('| a\nb'), '<p>| a\nb</p>');
});

let dir = '';
const files: string[] = [];
before(() => {
  dir = mkdtempSync(join(tmpdir(), 'raft-site-'));
  execFileSync(process.execPath, ['--no-warnings', 'scripts/build-site.ts', '--out', dir], { cwd: resolve(import.meta.dirname, '..') });
  files.push(...(readdirSync(dir, { recursive: true }) as string[]).filter((f) => f.endsWith('.html')).sort());
});
after(() => rmSync(dir, { recursive: true, force: true }));
const page = (f: string): string => readFileSync(join(dir, f), 'utf8');
/** What a reader sees: no scripts, code or tags. */
const seen = (f: string): string => page(f).replace(/<(script|style|pre|code)\b[\s\S]*?<\/\1>/g, '').replace(/<[^>]*>/g, '');

test('the site has its pages, and each link in it leads somewhere', () => {
  assert.deepEqual(files, ['404.html', ...['changelog', 'demo', 'guide'].map((d) => `${d}/index.html`), 'index.html', ...['operations', 'security'].map((d) => `${d}/index.html`)]);
  let checked = 0;
  for (const f of files) {
    const ids = [...page(f).matchAll(/ id="([^"]+)"/g)].map((m) => m[1]);
    assert.equal(new Set(ids).size, ids.length, `${f} has an id twice`);
    for (const [, href = ''] of page(f).replace(/<script\b[\s\S]*?<\/script>/g, '').matchAll(/ (?:href|src)="([^"]+)"/g)) {
      if (/^(https:\/\/github\.com\/casazium\/raft|https:\/\/casazium\.com\/$)/.test(href)) continue;
      assert.doesNotMatch(href, /^[a-z]+:/, `${f}: ${href}`);
      const [path = '', anchor] = href.split('#') as [string, string?];
      let to = path === '' ? join(dir, f) : path.startsWith('/') ? join(dir, path) : resolve(dir, dirname(f), path);
      if (path.endsWith('/')) to = join(to, 'index.html');
      assert.ok(existsSync(to), `${f}: ${href}`);
      if (anchor && !anchor.startsWith('seed=')) assert.ok(readFileSync(to, 'utf8').includes(` id="${anchor}"`), `${f}: ${href}`);
      checked++;
    }
  }
  assert.ok(checked > 100, `${checked} links`);
});

const decode = (s: string): string => s.replace(/&(lt|gt|quot|amp);/g, (_, e: string) => ({ lt: '<', gt: '>', quot: '"', amp: '&' })[e] as string);
const words = (s: string): string[] => s.match(/[\p{L}\p{N}]+/gu) ?? [];

test('every word of the guides is on their pages, in order, and their code is as it was written', () => {
  for (const [file, path] of [['README', 'guide'], ['OPERATIONS', 'operations'], ['THREAT_MODEL', 'security'], ['CHANGELOG', 'changelog']]) {
    const source = readFileSync(new URL(`../python/${file}.md`, import.meta.url), 'utf8').replace(/^\[!\[CI\].*\n/m, '');
    const main = page(`${path}/index.html`).match(/<main[^>]*>([\s\S]*)<\/main>/)?.[1] as string;
    const fences = [...source.matchAll(/^( *)```\w*\n([\s\S]*?)^ *```$/gm)].map(([, pad = '', body = '']) => body.replace(new RegExp(`^${pad}`, 'gm'), ''));
    assert.deepEqual([...main.matchAll(/<pre[^>]*><code>([\s\S]*?)<\/code><\/pre>/g)].map((m) => decode(m[1] as string)), fences, `${file}: its code`);
    const plain = source.replace(/^( *)```\w*$/gm, '').replace(/^ *\d+\. /gm, '').replace(/\]\([^()\s]+\)/g, '] ');
    const got = words(decode(main.replace(/<[^>]*>/g, ' ')));
    // Marks inside a word (`a`s, **b**c) part it on the page and not in the source, so the letters are compared.
    assert.equal(got.join(''), words(plain).join(''), `${file}: its words`);
    assert.ok(got.length > 250, `${file}: ${got.length} words`);
  }
});

test('the guides are whole, with no Markdown left over, and name each other by links', () => {
  for (const [file, path] of [['README', 'guide'], ['OPERATIONS', 'operations'], ['THREAT_MODEL', 'security'], ['CHANGELOG', 'changelog']]) {
    const source = readFileSync(new URL(`../python/${file}.md`, import.meta.url), 'utf8');
    const made = page(`${path}/index.html`);
    const fences = (source.match(/^ *```\w*$/gm) ?? []).length / 2;
    assert.equal((made.match(/<pre/g) ?? []).length, fences, `${file}: its fences`);
    const prose = source.replace(/^ *```[\s\S]*?^ *```$/gm, '');
    assert.equal((made.match(/<h[1-6] /g) ?? []).length, (prose.match(/^#+ /gm) ?? []).length, `${file}: its headings`);
    assert.equal((made.match(/<table/g) ?? []).length, (prose.match(/^\|[ :|-]+\|$/gm) ?? []).filter((l) => l.includes('-')).length, `${file}: its tables`);
    const left = seen(`${path}/index.html`).match(/.*(\*\*|`|\]\(|^#+ |^\s*\|).*/m);
    assert.equal(left, null, `${file}: ${left?.[0]}`);
  }
  assert.match(page('security/index.html'), /<a href="\.\.\/operations\/"><code>OPERATIONS\.md<\/code><\/a>/);
  assert.match(page('changelog/index.html'), /<a href="\.\.\/guide\/#versions-and-support"><code>README\.md<\/code><\/a>/);
});

test('the first page shows the README\'s own program, and a run in which the leader crashes and returns', () => {
  const first = page('index.html');
  assert.doesNotMatch(first, /<!--/);
  assert.match(first, /class Counter:[\s\S]*await c\.call\(\{&quot;add&quot;: 2\}\)/);
  const run = JSON.parse(first.match(/window\.RUN = (\{.*\});/)?.[1] ?? '') as { from: number; to: number; frames: { t: number; role: string[] }[]; messages: number[][]; story: { t: number; text: string }[] };
  assert.equal(run.story.length, 4);
  const role = (t: number): string[] => run.frames.filter((f) => f.t <= t).at(-1)?.role as string[];
  const crashed = role(run.from).indexOf('leader');
  assert.equal(role(run.story[1]?.t as number)[crashed], 'down');
  assert.ok(!role(run.story[1]?.t as number).includes('leader'));
  assert.ok(role(run.story[2]?.t as number).includes('leader'));
  assert.equal(role(run.to)[crashed], 'follower');
  const next = role(run.story[2]?.t as number).indexOf('leader');
  run.story.forEach((s, i) => assert.ok(s.text.startsWith(`Server ${i === 2 ? next : crashed} `), s.text));
  new Script(first.match(/<script>([\s\S]*?)<\/script>/)?.[1] as string); // it parses
  const version = readFileSync(new URL('../python/raft_kv/version.py', import.meta.url), 'utf8').match(/__version__ = "(.*)"/)?.[1] as string;
  assert.ok(first.includes(`Version ${version}.`));
  for (const [, , sent = 0, due = 0] of run.messages) assert.ok(sent <= due && due >= run.from);
});

test('the demo is the visualizer, with the way back', () => {
  const demo = page('demo/index.html');
  assert.match(demo, /<body>\n<nav class="top"[^>]*><span class="brand"><a href="\.\.\/">Raft<\/a>[\s\S]*<\/nav>\n<header>/);
  assert.match(demo, /<\/main>[\s\S]*<footer class="foot">[\s\S]*<\/footer>\n<\/body>/);
  assert.match(demo, /type="importmap"/);
  const links = [...page('index.html').matchAll(/demo\/#([^"]+)">([^<]+)</g)].map(([, hash = '', label]) => [label, decode(hash)]);
  assert.deepEqual(links.map(([label]) => label), ['Clean run', 'Reply before sync', 'Read without quorum', 'Retry applied twice']);
  for (const [label, hash] of links) {
    const [, seed, profile, bug] = demo.match(new RegExp(`label: '${label}', seed: (\\d+), profile: '(\\w+)', bug: '(\\w*)', reads: 'readIndex'`)) as RegExpMatchArray;
    assert.equal(hash, `seed=${seed}&profile=${profile}${bug ? `&bug=${bug}` : ''}`);
  }
});

test('each page says where it is, and the one for a wrong address works from any', () => {
  for (const f of files) {
    assert.match(page(f), /<main\b/, f);
    if (f.includes('/')) assert.match(page(f), new RegExp(`<a href="\\.\\./${dirname(f)}/" aria-current="page">`));
  }
  for (const [, href = ''] of page('404.html').matchAll(/<(?:a|link rel="stylesheet") [^>]*?href="([^"]+)"/g)) assert.match(href, /^(\/|https:|#main)/);
});

test('every page is of casazium.com\'s family: its name in the bar and the footer, its fonts, and one theme', () => {
  const css = readdirSync(dir).filter((f) => f.endsWith('.css')).sort();
  assert.deepEqual(css, ['demo.css', 'shell.css', 'style.css']);
  for (const f of files) {
    const up = f === '404.html' ? '/' : f === 'index.html' ? './' : '../';
    for (const part of ['nav class="top"', 'footer class="foot"']) {
      assert.equal(page(f).split(`<${part}`).length, 2, `${f}: ${part}`);
      assert.ok(page(f).split(`<${part}`)[1]?.replace(/^[^>]*>/, '').startsWith(`<span class="brand"><a href="${up}">Raft</a> <a href="https://casazium.com/">by Casazium</a></span>`), `${f}: ${part}`);
    }
    const sheets = [...page(f).matchAll(/<link rel="stylesheet" href="([^"]+)">/g)].map((m) => m[1]);
    const root = up === './' ? '' : up;
    assert.deepEqual(sheets, [`${root}shell.css`, `${root}${f.startsWith('demo/') ? 'demo' : 'style'}.css`], f);
    assert.deepEqual(page(f).match(/<link rel="(icon|apple-touch-icon)"[^>]*>/g), [`<link rel="icon" href="${root}favicon.ico" sizes="32x32">`,
      `<link rel="icon" href="${root}favicon.svg" type="image/svg+xml">`, `<link rel="apple-touch-icon" href="${root}apple-touch-icon.png">`], f);
  }
  for (const f of [...files, ...css]) assert.doesNotMatch(page(f), /f5c13d|light-dark\(/i, f);
  assert.match(page('demo/index.html'), /<html lang="en" data-theme="light">/); // or it is dark where the reader's system is
  const all = css.map(page).join('\n');
  assert.doesNotMatch(all, /prefers-color-scheme/);
  assert.doesNotMatch(all, /outline(-width)?: *(0|none)/);
  const defined = new Set([...all.matchAll(/(--[\w-]+):/g)].map((m) => m[1]));
  for (const [, name] of all.matchAll(/var\((--[\w-]+)/g)) assert.ok(defined.has(name), `${name} is not defined`);
  // Its icon, to the byte: website/public there.
  for (const [f, sum] of [
    ['favicon.ico', 'fbc4dc61cff4144ce791206340c351e9f02ef89d15b83391c4e6cfa4f0c4fded'],
    ['favicon.svg', '75215d928392d0234ff6dbb7079004388f4dd199e21dc1daa5dcb3377541a948'],
    ['apple-touch-icon.png', '7220540211139cf795c897a3ded43a3a46da2dff21cc99861335fe742caacb34'],
  ] as const) assert.equal(createHash('sha256').update(readFileSync(join(dir, f))).digest('hex'), sum, f);
  // casazium.com's (its shared/styles/shell.css), as of 2026-12-25.
  const shell = page('shell.css');
  const colors = { ink: '16150f', 'ink-2': '43413a', 'ink-3': '5b584c', muted: '6b6858', paper: 'f7f6f3', 'paper-2': 'f2f0ec', 'paper-3': 'fdfcfa', rule: 'e0ded7', 'rule-strong': 'c9c6bb', 'on-dark': 'f7f6f3', 'on-dark-2': 'cfcdc3', 'on-dark-3': 'a5a294' };
  for (const [name, value] of Object.entries(colors)) assert.ok(shell.includes(`--cz-${name}: #${value};`), name);
  assert.match(shell, /--side: max\(24px, calc\(50% - 536px\)\);/); // 1120 = 2 * (536 + 24)
  assert.match(shell, /html \{ scroll-padding-top: 76px; \}/); // on the demo too, whose bar also stays
  assert.match(page('style.css'), /^h1 \{ font-size: clamp\(34px, 4\.8vw, 56px\); line-height: 1\.08; letter-spacing: -\.03em;/m);
  // Any other color is one of the picture's or the demo's, which say something.
  const known = new Set([...Object.values(colors), '176a40']);
  for (const [, color = ''] of all.matchAll(/#([0-9a-f]{3,8})\b/gi)) assert.ok(known.has(color.toLowerCase()), `#${color}`);
  assert.doesNotMatch(all.replace(/\/\*[\s\S]*?\*\//g, ''), /\b(yellow|gold|orange|amber)\b/);
  for (const [, family, weight, file] of shell.matchAll(/font-family: "IBM Plex (\w+)"; font-weight: (\d+);[^}]*url\("([^"]+)"\)/g)) assert.equal(file, `fonts/ibm-plex-${family?.toLowerCase()}-latin-${weight}.woff2`);
  const fonts = [...page('shell.css').matchAll(/@font-face \{[^}]*url\("([^"]+)"\)/g)].map((m) => m[1] as string);
  assert.equal(fonts.length, 5);
  // Relative to the stylesheet, so a page at any address has them.
  for (const f of fonts) assert.equal(readFileSync(join(dir, f)).subarray(0, 4).toString(), 'wOF2', f);
  assert.match(page('fonts/IBM-Plex-LICENSE.txt'), /SIL OPEN FONT LICENSE/i);
});

test('nothing on it is asked of another host', () => {
  for (const f of [...files, 'shell.css', 'style.css', 'demo.css']) assert.doesNotMatch(page(f).replace(/<a [^>]*>/g, ''), /(?:src|href)="(?:https?:)?\/\/|@import|url\(\s*["']?https?:/, f);
});

test('the container is given what the site is made from, and nothing else of the repository', () => {
  const at = (f: string): string => readFileSync(new URL(`../site/${f}`, import.meta.url), 'utf8');
  const lines = at('Dockerfile.dockerignore').split('\n').filter((l) => l !== '' && !l.startsWith('#'));
  assert.equal(lines[0], '*', 'all is left out, but for');
  const kept = lines.filter((l) => l.startsWith('!')).map((l) => l.slice(1));
  for (const f of kept) assert.ok(existsSync(new URL(`../${f}`, import.meta.url)), f);
  assert.deepEqual(kept.filter((f) => f.startsWith('python')), [...['README', 'OPERATIONS', 'THREAT_MODEL', 'CHANGELOG'].map((f) => `python/${f}.md`), 'python/raft_kv/version.py']);
  for (const [, from = ''] of at('Dockerfile').matchAll(/^COPY (?!--from)(\S+)/gm)) assert.ok(kept.some((k) => k === from || k.startsWith(`${from}/`) || from.startsWith(`${k}/`)), from);
  assert.match(at('Dockerfile'), /^USER 65534$/m);
  const caddy = at('Caddyfile');
  assert.match(caddy, /default-src 'none'; script-src 'unsafe-inline' data:; style-src 'self' 'unsafe-inline'; img-src 'self'; font-src 'self';/);
  // Fonts are kept for a week; what else there is, and the answer to a wrong address, is asked for again.
  assert.match(caddy, /^\t\t\?Cache-Control no-cache$/m);
  assert.match(caddy, /^\theader \/fonts\/\* Cache-Control max-age=604800$/m);
  assert.match(caddy, /handle_errors \{\n\t\timport headers\n\t\theader Cache-Control no-cache\n/);
  assert.equal((caddy.match(/^\t+import headers$/gm) ?? []).length, 2, 'the pages and the errors have the headers');
});
