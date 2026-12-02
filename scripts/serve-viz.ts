// Build the visualizer, then serve it over http (some browsers restrict file:// pages).
// Usage: node --no-warnings scripts/serve-viz.ts [--port 4180]
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const { values } = parseArgs({ options: { port: { type: 'string', default: '4180' } } });
execFileSync(process.execPath, ['--no-warnings', resolve(root, 'scripts/build-viz.ts')], { stdio: 'inherit' });
const page = resolve(root, 'viz/dist/raft-viz.html');
createServer((req, res) => {
  if (req.url !== '/' && !req.url?.startsWith('/?') && !req.url?.startsWith('/#')) {
    res.writeHead(404).end('not found');
    return;
  }
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' });
  res.end(readFileSync(page));
}).listen(Number(values.port), '127.0.0.1', () => console.log(`raft visualizer at http://localhost:${values.port}/`));
