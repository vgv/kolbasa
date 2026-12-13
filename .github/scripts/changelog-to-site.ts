/**
 * Puts the releases from CHANGELOG.md into site/changelog.html.
 *
 * The page keeps its releases in a JavaScript array between the `REL:BEGIN` and `REL:END` markers; this script rewrites
 * that array from CHANGELOG.md, so the page never needs editing by hand. The Pages workflow runs it before every deploy.
 *
 * Usage: bun changelog-to-site.ts [CHANGELOG.md] [site/changelog.html]
 * Without arguments it works on the repository it is in, from any directory.
 */

import { readFileSync, writeFileSync } from 'node:fs';
import { basename, dirname, join, resolve } from 'node:path';
import * as sitenav from './sitenav.ts';

const REPO = sitenav.REPO;
const ROOT = resolve(import.meta.dir, '..', '..');

const KINDS: Record<string, string> = {
  'Breaking changes': 'b',
  'Schema': 's',
  'Added': 'a',
  'Changed': 'c',
  'Fixed': 'f',
};

const RELEASE = /^## \[(\d+\.\d+\.\d+)\]\(([^)]*)\) - \d{4}-\d{2}-\d{2}$/;
const COMPARE = /\/compare\/v(\d+\.\d+\.\d+)\.\.\.v/;
const SECTION = /^### (.+)$/;
// The pull request link that ends a summary: the page links to the diff instead, so it is cut off
const PR = /\s*\(\[#(\d+)\]\([^)]*\)\)/g;
const LINK = /\[([^\]]+)\]\((?:<([^>]+)>|([^)\s]+))\)/g;

const BEGIN = '/* REL:BEGIN */';
const END = '/* REL:END */';

interface Release {
  v: string;
  h: string;
  i: [string, string][];
  previous: string | null;
}

function fail(message: string): never {
  console.error(`changelog-to-site: ${message}`);
  process.exit(1);
}

/**
 * Points every link where the changelog page can follow it: a doc of the site's documentation becomes its page,
 * docs/<slug>.html, any other path in the repository its page on GitHub.
 */
function links(text: string, docs: Map<string, sitenav.Page>): string {
  const absolute = (_: string, label: string, angled?: string, plain?: string): string => {
    let target = (angled ?? plain)!;
    if (!/^https?:\/\//.test(target)) {
      const [path = '', ...rest] = target.split('#');
      const anchor = rest.join('#');
      const file = path.replaceAll('%20', ' ');
      const doc = dirname(file) === 'docs' ? docs.get(basename(file)) : undefined;
      target = doc ? `docs/${doc.slug}.html` + (anchor ? `#${anchor}` : '') : `${REPO}/blob/main/${target}`;
    }
    return `[${label}](${target.replaceAll(' ', '%20')})`;
  };

  // Code blocks are left as they are
  return text
    .split(/(```[\s\S]*?\n```)/)
    .map(part => (part.startsWith('```') ? part : part.replace(LINK, absolute)))
    .join('');
}

/**
 * Joins a Markdown list, whose items may wrap onto indented lines, into one string per item. A fenced code block inside
 * an item keeps its lines: it stays in the string as a fence, with newlines around it, for the page to render.
 */
function bullets(lines: string[]): string[] {
  const items: string[] = [];
  let fence: string | null = null;
  const append = (text: string) => {
    items[items.length - 1] += text;
  };
  for (const line of lines) {
    if (fence !== null) {
      if (!line.startsWith('  ') && line.trim()) fail(`unclosed code block in a list: ${JSON.stringify(line)}`);
      const code = line.slice(2);
      append('\n' + code);
      if (code.trim() === fence) fence = null;
    } else if (line.startsWith('- ')) {
      items.push(line.slice(2).trim());
    } else if (line.startsWith('  ') && items.length) {
      const text = line.trim();
      if (text.startsWith('```')) {
        fence = '```';
        append('\n' + text);
      } else if (items[items.length - 1]!.endsWith('```')) {
        append('\n' + text);
      } else {
        append(' ' + text);
      }
    } else if (line.trim()) {
      fail(`unexpected line in a list: ${JSON.stringify(line)}`);
    }
  }
  if (fence !== null) fail('unclosed code block at the end of a list');
  return items;
}

function parseChangelog(text: string, docs: Map<string, sitenav.Page>): Release[] {
  const releases: Release[] = [];
  for (const block of text.split(/^(?=## )/m).filter(b => b.startsWith('## '))) {
    const lines = block.replace(/\n+$/, '').split('\n');
    const m = RELEASE.exec(lines[0]!);
    if (!m) fail(`unexpected release heading: ${JSON.stringify(lines[0])}`);
    const [, version, link] = m as unknown as [string, string, string];
    const previous = COMPARE.exec(link);

    // Everything before the first `###` is the summary: one paragraph, or `Highlights (#PR):` and a list
    const body = lines.slice(1);
    let first = body.findIndex(line => SECTION.test(line));
    if (first < 0) first = body.length;
    const intro = body.slice(0, first).filter(line => line.trim());
    let headline: string;
    if (intro[0]?.startsWith('Highlights')) {
      const highlights = bullets(intro.slice(1));
      if (!highlights.length) fail(`${version}: Highlights without a list`);
      headline = highlights.map(h => h.replace(/\.+$/, '')).join('. ') + '.';
    } else {
      headline = intro.map(line => line.trim()).join(' ').replace(PR, '').trim();
    }

    const items: [string, string][] = [];
    let kind: string | null = null;
    let section: string[] = [];
    for (const line of [...body.slice(first), '### END']) {
      const s = SECTION.exec(line);
      if (!s) {
        section.push(line);
        continue;
      }
      if (kind) items.push(...bullets(section).map(item => [kind!, links(item, docs)] as [string, string]));
      if (s[1] === 'END') break;
      kind = KINDS[s[1]!] ?? fail(`${version}: unknown section ${JSON.stringify(s[1])}`);
      section = [];
    }

    releases.push({ v: version, h: links(headline, docs), i: items, previous: previous ? previous[1]! : null });
  }

  if (!releases.length) fail('no releases found');
  return releases;
}

/**
 * A JavaScript literal that is safe inside a <script> element. An array is written with ", " between its values.
 */
function js(value: string | string[]): string {
  const literal = Array.isArray(value)
    ? `[${value.map(v => JSON.stringify(v)).join(', ')}]`
    : JSON.stringify(value);
  return literal.replaceAll('</', '<\\/');
}

function render(releases: Release[]): string {
  const out = ['const REL = ['];
  releases.forEach((r, n) => {
    const head = `v:${js(r.v)}, h:${js(r.h)}`;
    const tail = n < releases.length - 1 ? ',' : '';
    if (!r.i.length) {
      out.push(` {${head}, i:[]}${tail}`);
      return;
    }
    out.push(` {${head}, i:[`);
    r.i.forEach((item, k) => out.push(`  ${js(item)}` + (k < r.i.length - 1 ? ',' : '')));
    out.push(` ]}${tail}`);
  });
  out.push('];');
  // The version before the oldest entry: the upgrade picker offers it as "… or older"
  const oldest = releases[releases.length - 1]!;
  if (!oldest.previous) fail(`${oldest.v}: no compare link to the previous version`);
  out.push(`const OLDER = ${js(oldest.previous)};`);
  return out.join('\n');
}

function main() {
  const changelog = process.argv[2] ?? join(ROOT, 'CHANGELOG.md');
  const page = process.argv[3] ?? join(ROOT, 'site', 'changelog.html');

  // The docs of the site's documentation, so a link to one leads to its page; docs-nav.yml is in site/, next to the page
  let docs: Map<string, sitenav.Page>;
  try {
    docs = sitenav.pageByFile(sitenav.load(join(dirname(page), 'docs-nav.yml')));
  } catch (e) {
    if (e instanceof sitenav.NavError) fail(e.message);
    throw e;
  }
  const releases = parseChangelog(readFileSync(changelog, 'utf8'), docs);
  let html = readFileSync(page, 'utf8');

  const start = html.indexOf(BEGIN);
  const end = html.indexOf(END);
  if (start < 0 || end < start) fail(`${page}: no ${BEGIN} ... ${END} markers`);
  html = html.slice(0, start + BEGIN.length) + '\n' + render(releases) + '\n' + html.slice(end);

  writeFileSync(page, html);
  console.log(`changelog-to-site: ${releases.length} releases, latest ${releases[0]!.v}`);
}

main();
