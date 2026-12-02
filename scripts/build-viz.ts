// Build the browser visualizer as one self-contained HTML file: no server, no bundler.
// Every module the viewer imports is type-stripped, rewritten to a bare specifier and inlined as a
// data: URL under an import map, so the page runs the very simulator the tests run.
// Usage: node --no-warnings scripts/build-viz.ts [--out viz/dist/raft-viz.html]
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { stripTypeScriptTypes } from 'node:module';
import { dirname, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const { values } = parseArgs({ options: { out: { type: 'string', default: 'viz/dist/raft-viz.html' } } });

const IMPORT = /(\bfrom\s*|\bimport\s*)(['"])(\.{1,2}\/[^'"]+)\2/g;
const modules = new Map<string, string>(); // specifier -> data URL

/** Rewrite relative imports in `code` (from file `file`) to bare specifiers, loading each target. */
function rewrite(code: string, file: string): string {
  return code.replace(IMPORT, (_m, kw: string, q: string, spec: string) => `${kw}${q}${load(resolve(dirname(file), spec))}${q}`);
}

function load(file: string): string {
  const spec = `@raft/${relative(root, file)}`;
  if (modules.has(spec)) return spec;
  modules.set(spec, ''); // reserve, in case of cycles
  let code = readFileSync(file, 'utf8');
  if (file.endsWith('.ts')) code = stripTypeScriptTypes(code);
  code = rewrite(code, file);
  modules.set(spec, `data:text/javascript;base64,${Buffer.from(code).toString('base64')}`);
  return spec;
}

const appFile = resolve(root, 'viz/app.js');
const app = rewrite(readFileSync(appFile, 'utf8'), appFile);
const importMap = JSON.stringify({ imports: Object.fromEntries(modules) });
const page = readFileSync(resolve(root, 'viz/index.html'), 'utf8')
  .replace('<!--IMPORTMAP-->', () => `<script type="importmap">${importMap}</script>`)
  .replace('<!--APP-->', () => `<script type="module">\n${app.replaceAll('</script', '<\\/script')}\n</script>`);

const out = resolve(root, values.out);
mkdirSync(dirname(out), { recursive: true });
writeFileSync(out, page);
console.log(`wrote ${relative(process.cwd(), out)} (${modules.size} modules, ${(page.length / 1024).toFixed(0)} KB)`);
console.log(`open file://${out}`);
