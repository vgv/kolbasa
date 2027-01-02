/**
 * Serves site/ at http://localhost:8000, to look at the site after a build. Nothing else is needed: Bun has the server.
 *
 * Usage: bun serve.ts [port]
 */

import { existsSync, statSync } from 'node:fs';
import { join, normalize, resolve } from 'node:path';

const SITE = resolve(import.meta.dir, '..', '..', 'site');
const PORT = Number(process.argv[2] ?? 8000);

const server = Bun.serve({
  port: PORT,
  fetch(request) {
    let path = normalize(decodeURIComponent(new URL(request.url).pathname));
    if (path.includes('..')) return new Response('Not found', { status: 404 });
    let file = join(SITE, path);
    // A directory is its index.html, the way GitHub Pages serves it
    if (existsSync(file) && statSync(file).isDirectory()) file = join(file, 'index.html');
    if (!existsSync(file)) return new Response('Not found', { status: 404 });
    return new Response(Bun.file(file));
  },
});

console.log(`serve: ${SITE} at http://localhost:${server.port}/`);
