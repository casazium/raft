// Build the site, then serve it on this machine only.
// Usage: node --no-warnings scripts/serve-site.ts [--port 4181]
import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { dirname, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const { values } = parseArgs({ options: { port: { type: 'string', default: '4181' } } });
execFileSync(process.execPath, ['--no-warnings', resolve(root, 'scripts/build-site.ts')], { stdio: 'inherit' });
const dist = resolve(root, 'site/dist');
createServer((req, res) => {
  const path = (req.url ?? '/').replace(/[?#].*$/, '');
  const file = resolve(dist, `.${path.endsWith('/') ? `${path}index.html` : path}`);
  if (file.startsWith(dist + sep) && existsSync(resolve(file, 'index.html'))) return void res.writeHead(308, { location: `${path.replace(/^\/+/, '/')}/` }).end();
  const type = { css: 'text/css; charset=utf-8', woff2: 'font/woff2', svg: 'image/svg+xml', ico: 'image/x-icon', png: 'image/png', txt: 'text/plain; charset=utf-8' }[file.replace(/.*\./, '')] ?? 'text/html; charset=utf-8';
  try {
    if (!file.startsWith(dist + sep)) throw new Error('outside the site');
    const body = readFileSync(file);
    res.writeHead(200, { 'content-type': type, 'cache-control': 'no-store' }).end(body);
  } catch {
    res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }).end('There is no such page.');
  }
}).listen(Number(values.port), '127.0.0.1', () => console.log(`the site is at http://localhost:${values.port}/`));
