/**
 * Puts the address of the site into its pages and writes site/sitemap.xml. The Pages workflow runs it before every
 * deploy, after the docs are built.
 *
 * The pages of site/ keep their own address relative, as it differs between the repository and a fork: og:url,
 * og:image, the canonical link and the url of the JSON-LD. A link preview, a search engine and the JSON-LD need it
 * absolute, so this puts the address of the site in front. It checks every page has a canonical link and an og:url,
 * the same, and an og:image that exists. The docs pages are built with the address in place, by docs-to-site.ts.
 *
 * The sitemap lists every page of the site: the pages of site/ and the docs pages of docs-nav.yml. A page's lastmod is
 * the date of the last commit to its source, the page itself or its .md file.
 *
 * Usage: bun site-urls.ts --base-url URL [--repo-root DIR]
 */

import { spawnSync } from 'node:child_process';
import { existsSync, readdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import * as sitenav from './sitenav.ts';

function fail(message: string): never {
  console.error(`site-urls: ${message}`);
  process.exit(1);
}

/**
 * The date of the last commit to a file, 2026-12-13; undefined outside a Git checkout or for a file never committed.
 */
function lastCommit(root: string, file: string): string | undefined {
  const git = spawnSync('git', ['log', '-1', '--format=%cs', '--', file], { cwd: root, encoding: 'utf8' });
  return git.status === 0 && git.stdout.trim() ? git.stdout.trim() : undefined;
}

function xml(text: string): string {
  return text.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
}

const OG = /(<meta property="og:(url|image)" content=")([^"]*)(">)/g;
const CANONICAL = /(<link rel="canonical" href=")([^"]*)(">)/g;
const LD_URL = /("url": ")([^"]*)(")/g;

function main() {
  const { values: args } = parseArgs({
    options: {
      'base-url': { type: 'string' },
      'repo-root': { type: 'string', default: resolve(import.meta.dir, '..', '..') },
    },
  });
  if (!args['base-url']) fail('--base-url is required');
  // The address of the site as a directory, so a relative address resolves inside it
  const base = args['base-url'].replace(/\/+$/, '') + '/';
  const root = resolve(args['repo-root']);
  const site = join(root, 'site');
  const absolute = (address: string) => new URL(address, base).href;

  // The pages of site/: their addresses made absolute, and checked
  // The landing page first, the rest by name
  const pages = readdirSync(site)
    .filter(name => name.endsWith('.html'))
    .sort((a, b) => Number(b === 'index.html') - Number(a === 'index.html') || a.localeCompare(b));
  const urls: { loc: string; lastmod?: string }[] = [];
  for (const name of pages) {
    const path = join(site, name);
    const html = readFileSync(path, 'utf8')
      .replace(OG, (_, open: string, _kind: string, address: string, close: string) => open + absolute(address) + close)
      .replace(CANONICAL, (_, open: string, address: string, close: string) => open + absolute(address) + close)
      .replace(/<script type="application\/ld\+json">[\s\S]*?<\/script>/g, block =>
        block.replace(LD_URL, (_, open: string, address: string, close: string) => open + absolute(address) + close));

    const canonical = /<link rel="canonical" href="([^"]*)">/.exec(html)?.[1];
    const ogUrl = /<meta property="og:url" content="([^"]*)">/.exec(html)?.[1];
    const ogImage = /<meta property="og:image" content="([^"]*)">/.exec(html)?.[1];
    if (!canonical) fail(`site/${name}: no <link rel="canonical">`);
    if (ogUrl !== canonical) fail(`site/${name}: og:url ${ogUrl} is not the canonical address ${canonical}`);
    if (!ogImage) fail(`site/${name}: no og:image`);
    if (!ogImage.startsWith(base) || !existsSync(join(site, ogImage.slice(base.length)))) {
      fail(`site/${name}: og:image ${ogImage} is not a file of the site`);
    }
    writeFileSync(path, html);
    urls.push({ loc: canonical, lastmod: lastCommit(root, `site/${name}`) });
  }

  // The docs pages, in the order of docs-nav.yml
  let docs: sitenav.Page[];
  try {
    docs = sitenav.pages(sitenav.load(join(site, 'docs-nav.yml')));
  } catch (e) {
    if (e instanceof sitenav.NavError) fail(e.message);
    throw e;
  }
  for (const page of docs) {
    if (!existsSync(join(site, 'docs', `${page.slug}.html`))) fail(`site/docs/${page.slug}.html is not built`);
    urls.push({ loc: absolute(`docs/${page.slug}.html`), lastmod: lastCommit(root, sitenav.repoPath(page.file)) });
  }

  const entries = urls.map(u => `  <url><loc>${xml(u.loc)}</loc>${u.lastmod ? `<lastmod>${u.lastmod}</lastmod>` : ''}</url>`);
  writeFileSync(join(site, 'sitemap.xml'),
    '<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
    + entries.join('\n') + '\n</urlset>\n');
  console.log(`site-urls: ${pages.length} pages with absolute addresses, ${urls.length} pages in sitemap.xml`);
}

main();
