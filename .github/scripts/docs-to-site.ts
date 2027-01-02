/**
 * Builds the documentation pages of the site from docs/*.md, then checks every link of the site.
 *
 * site/docs-nav.yml says which docs become pages, in which groups and in which order. Every page goes to
 * site/docs/<slug>.html and is self-contained, like the other pages of the site. The diagrams drawn in the docs with
 * box-drawing characters become SVG here, at build time, in the colors of the site. A few are drawn by hand instead:
 * .github/scripts/diagrams/diagrams.yml says which block each of them replaces, so the docs themselves carry nothing for
 * the site.
 *
 * The build fails on anything it can't turn into a working page: a doc that docs-nav.yml doesn't list, a link to a file or
 * a heading that doesn't exist, a diagram language it can't draw, a block whose drawing wasn't redrawn. The last step
 * checks the links of all pages of the site, the hand-written ones included.
 *
 * With --lenient each of those is a warning instead, and the page gets the closest thing that works: a link to the file
 * on GitHub, the diagram drawn from its block, a code block. The workflow builds a pull request strictly, so a problem is
 * fixed before the merge, and a deploy leniently, so a doc pushed with a problem never keeps the site from updating.
 * A broken docs-nav.yml or template fails either way: then there is no site to build.
 *
 * Usage: bun docs-to-site.ts [--base-url URL] [--repo-root DIR] [--lenient]
 * Without --repo-root it works on the repository it is in, from any directory.
 */

import { createHash } from 'node:crypto';
import { copyFileSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { posix, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import markdownIt, { type MarkdownIt, type Token } from 'markdown-it';
import { parse as parseYaml } from 'yaml';
import { esc, highlight, LANGUAGES } from './highlight.ts';
import * as sitenav from './sitenav.ts';

const { join, dirname, relative, normalize } = posix;

const REPO = sitenav.REPO;
const DEFAULT_BASE_URL = 'https://vgv.github.io/kolbasa';
const SCRIPTS = import.meta.dir;

// Inline code with one of these names becomes a colored state label
const STATES: Record<string, string> = {
  SCHEDULED: 'sched', READY: 'ready', IN_FLIGHT: 'flight', RETRY: 'retry', DEAD: 'dead', COMPLETED: 'done',
};
const STATE_NAMES = Object.keys(STATES).join('|');

// Which docs become pages, in which groups and order
const NAV = 'site/docs-nav.yml';

// The diagrams drawn by hand, and which block of which doc each one replaces
const DRAWN_DIR = join(SCRIPTS, 'diagrams');
const DRAWN_LIST = join(DRAWN_DIR, 'diagrams.yml');

// Diagram languages that need a renderer this build doesn't have
const UNSUPPORTED_DIAGRAMS = new Set(['mermaid', 'plantuml', 'dot', 'graphviz']);

const TEMPLATE = readFileSync(join(SCRIPTS, 'docs-page.html'), 'utf8');

class BuildError extends Error {}

/**
 * What diagrams.yml calls a block by: the start of the SHA-256 of its text.
 */
function blockHash(code: string): string {
  return createHash('sha256').update(code, 'utf8').digest('hex').slice(0, 8);
}

/**
 * A path as it goes into a URL: every character but letters, digits, "_.-~" and "/" percent-encoded.
 */
function quote(path: string): string {
  return encodeURIComponent(path)
    .replaceAll('%2F', '/')
    .replace(/[!'()*]/g, c => '%' + c.charCodeAt(0).toString(16).toUpperCase());
}

function unquote(text: string): string {
  try {
    return decodeURIComponent(text);
  } catch {
    return text;
  }
}

/**
 * The part of a string before the first separator and the part after it; the second is empty without one.
 */
function partition(text: string, separator: string): [string, string] {
  const i = text.indexOf(separator);
  return i < 0 ? [text, ''] : [text.slice(0, i), text.slice(i + separator.length)];
}

const isFile = (path: string) => existsSync(path) && statSync(path).isFile();
const isDir = (path: string) => existsSync(path) && statSync(path).isDirectory();
const hasScheme = (href: string) => /^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(href);

// ---------------------------------------------------------------------------------------------------------------------
// Heading ids, the same as GitHub makes them, so an anchor in a .md link works on the site too

function githubSlug(text: string): string {
  return [...text.trim().toLowerCase()].filter(c => /[\p{L}\p{N} _-]/u.test(c)).join('').replaceAll(' ', '-');
}

/**
 * Unique ids within one document: a repeated heading gets -1, -2 and so on, as github-slugger does it.
 */
class Slugger {
  private readonly occurrences = new Map<string, number>();

  slug(text: string): string {
    const original = githubSlug(text);
    let slug = original;
    while (this.occurrences.has(slug)) {
      const n = this.occurrences.get(original)! + 1;
      this.occurrences.set(original, n);
      slug = `${original}-${n}`;
    }
    this.occurrences.set(slug, 0);
    return slug;
  }
}

/**
 * The plain text of an inline token: what a reader sees, without the Markdown.
 */
function inlineText(token: Token | undefined): string {
  return (token?.children ?? [])
    .map(child => {
      if (child.type === 'text' || child.type === 'code_inline') return child.content;
      if (child.type === 'softbreak' || child.type === 'hardbreak') return ' ';
      return '';
    })
    .join('');
}

/**
 * The ids GitHub gives the headings of a Markdown file: what an anchor in a link to it may name.
 */
function markdownHeadingIds(path: string): Set<string> {
  const tokens = markdownIt('commonmark').enable('table').parse(readFileSync(path, 'utf8'), {});
  const slugger = new Slugger();
  return new Set(tokens.flatMap((t, i) => (t.type === 'heading_open' ? [slugger.slug(inlineText(tokens[i + 1]))] : [])));
}

// ---------------------------------------------------------------------------------------------------------------------
// Code

const COPY_BUTTON = '<button class="copy" type="button" data-copy>Copy</button>';

/**
 * The language of a fence: the first word of its info string.
 */
function fenceLang(info: string): string {
  return info.trim().split(/\s+/)[0]!.toLowerCase();
}

function codeBlock(code: string, info: string): string {
  const lang = fenceLang(info);
  const known = LANGUAGES[lang];
  const name = known?.name ?? (lang ? lang[0]!.toUpperCase() + lang.slice(1).toLowerCase() : 'Text');
  const body = lang ? highlight(code, known?.grammar ?? lang) : esc(code);
  return `<div class="codebox"><div class="codehead"><span class="lang">${esc(name)}</span>${COPY_BUTTON}</div>`
    + `<pre><code>${body}</code></pre></div>\n`;
}

type Tab = [code: string, lang: string];

/**
 * Neighboring Kotlin and Java blocks: one box with a tab for each. The choice is shared with the landing page.
 */
function tabbedCodeBlock(blocks: Tab[]): string {
  const tabs: string[] = [];
  const panes: string[] = [];
  blocks.forEach(([code, lang], n) => {
    const { name, grammar } = LANGUAGES[lang]!;
    tabs.push(`<button class="tab" role="tab" type="button" aria-selected="${n === 0}" data-lang="${name}">${name}</button>`);
    panes.push(`<pre data-lang="${name}"${n === 0 ? '' : ' hidden'}><code>${highlight(code, grammar)}</code></pre>`);
  });
  return `<div class="codebox" data-tabs><div class="codehead" role="tablist">${tabs.join('')}${COPY_BUTTON}</div>`
    + `${panes.join('')}</div>\n`;
}

// ---------------------------------------------------------------------------------------------------------------------
// Diagrams drawn with box-drawing characters, turned into SVG

type Dir = 'l' | 'r' | 'u' | 'd';

const LINE_CHARS: Record<string, string> = {
  '─': 'lr', '│': 'ud', '┌': 'rd', '┐': 'ld', '└': 'ru', '┘': 'lu',
  '├': 'udr', '┤': 'udl', '┬': 'lrd', '┴': 'lru', '┼': 'lrud',
};
const HEADS: Record<string, Dir> = { '▶': 'r', '►': 'r', '◀': 'l', '◄': 'l', '▼': 'd', '▲': 'u' };
const OPPOSITE: Record<Dir, Dir> = { l: 'r', r: 'l', u: 'd', d: 'u' };
const STEP: Record<Dir, [number, number]> = { l: [0, -1], r: [0, 1], u: [-1, 0], d: [1, 0] };
const CORNERS = new Set(['┌', '┐', '└', '┘']);
const CELL_W = 8.4;
const CELL_H = 20;
// Room at the sides of a diagram: a state label reaches past the text it sits under
const MARGIN = 6;
const stateRx = () => new RegExp(`\\b(${STATE_NAMES})\\b`, 'g');

// Where an arrow ends decides its color: a failed attempt is "bad", a finished message "ok"
const OUTCOMES: Record<string, string> = { retry: 'bad', dead: 'bad', done: 'ok' };
// Text that reads as an edge's label, send() or (timeout), is quieter than the names of things
const LABEL_RX = /^\(.*\)$|\(\)/;

function isDiagram(code: string): boolean {
  return [...code].some(c => c in LINE_CHARS);
}

const f1 = (n: number) => n.toFixed(1);

function diagram(code: string): string {
  const rows = code.replace(/\n+$/, '').split('\n');
  while (rows.length && !rows[0]!.trim()) rows.shift();
  const chars = rows.map(r => [...r]);
  const width = Math.max(...chars.map(r => r.length));
  const grid = chars.map(r => [...r, ...Array<string>(width - r.length).fill(' ')]);
  const height = grid.length;
  const key = (r: number, c: number) => `${r},${c}`;

  const at = (r: number, c: number) => (r >= 0 && r < height && c >= 0 && c < width ? grid[r]![c]! : ' ');
  // Whether the cell at r, c has a line going in this direction
  const joins = (r: number, c: number, direction: Dir) => (LINE_CHARS[at(r, c)] ?? '').includes(direction);

  // Every cell's line pieces: the directions a line leaves it in
  const dirs = new Map<string, Set<Dir>>();
  const heads: [number, number, Dir][] = [];
  const dots: [number, number][] = [];
  const used = new Set<string>();
  for (let r = 0; r < height; r++) {
    for (let c = 0; c < width; c++) {
      const ch = grid[r]![c]!;
      if (ch in LINE_CHARS) {
        dirs.set(key(r, c), new Set([...LINE_CHARS[ch]!] as Dir[]));
      } else if (ch in HEADS) {
        const d = HEADS[ch]!;
        const back = OPPOSITE[d];
        const [dr, dc] = STEP[back];
        dirs.set(key(r, c), joins(r + dr, c + dc, d) ? new Set([back]) : new Set());
        heads.push([r, c, d]);
      } else if (ch === '>' && joins(r, c - 1, 'r')) {
        dirs.set(key(r, c), new Set(['l']));
        heads.push([r, c, 'r']);
      } else if (ch === '<' && joins(r, c + 1, 'l')) {
        dirs.set(key(r, c), new Set(['r']));
        heads.push([r, c, 'l']);
      } else if (ch === '↑' && joins(r + 1, c, 'u')) {
        dirs.set(key(r, c), new Set(['d']));
        heads.push([r, c, 'u']);
      } else if (ch === '↓' && joins(r - 1, c, 'd')) {
        dirs.set(key(r, c), new Set(['u']));
        heads.push([r, c, 'd']);
      } else if (ch === '●') {
        dots.push([r, c]);
        used.add(key(r, c));
      }
    }
  }
  for (const k of dirs.keys()) used.add(k);

  // The state names in the text, with the cells they cover
  const stateAt = new Map<string, string>();
  for (let r = 0; r < height; r++) {
    for (const m of grid[r]!.join('').matchAll(stateRx())) {
      for (let c = m.index!; c < m.index! + m[0].length; c++) stateAt.set(key(r, c), STATES[m[1]!]!);
    }
  }

  // The state an arrowhead at r, c points at, if any: the name right after its tip, past a space or two
  const target = (r: number, c: number, d: Dir): string | undefined => {
    const [dr, dc] = STEP[d];
    for (const k of [1, 2, 3]) {
      const state = stateAt.get(key(r + dr * k, c + dc * k));
      if (state) return state;
      if (at(r + dr * k, c + dc * k) !== ' ') return undefined;
    }
    return undefined;
  };

  // An arrow into RETRY, DEAD or COMPLETED takes that outcome's color, back along its line to where it branches off
  const color = new Map<string, string>();
  for (const [r, c, d] of heads) {
    const outcome = OUTCOMES[target(r, c, d) ?? ''];
    if (!outcome) continue;
    let [cr, cc] = [r, c];
    let came: Dir = d;
    while (dirs.has(key(cr, cc))) {
      const here = dirs.get(key(cr, cc))!;
      color.set(key(cr, cc), outcome);
      const rest = [...here].filter(x => x !== came);
      if (rest.length !== 1 || (here.size > 2 && (cr !== r || cc !== c))) break;
      const out = rest[0]!;
      const [dr, dc] = STEP[out];
      const next = dirs.get(key(cr + dr, cc + dc));
      if (!next || next.size > 2) break;
      [cr, cc] = [cr + dr, cc + dc];
      came = OPPOSITE[out];
    }
  }

  // Straight runs of half-cell pieces, one path per color; a box corner is a curve instead
  const paths = new Map<string, string[]>();
  const addPath = (k: string, d: string) => (paths.get(k) ?? paths.set(k, []).get(k)!).push(d);
  const h: (string | null)[][] = Array.from({ length: height }, () => Array(2 * width).fill(null));
  const v: (string | null)[][] = Array.from({ length: width }, () => Array(2 * height).fill(null));
  for (const [cell, ds] of dirs) {
    const [r, c] = cell.split(',').map(Number) as [number, number];
    const k = color.get(cell) ?? '';
    if (CORNERS.has(grid[r]![c]!)) {
      const x0 = c * CELL_W;
      const y0 = r * CELL_H;
      const cx = x0 + CELL_W / 2;
      const cy = y0 + CELL_H / 2;
      const hx = ds.has('r') ? x0 + CELL_W : x0;
      const vy = ds.has('d') ? y0 + CELL_H : y0;
      addPath(k, `M${f1(hx)} ${f1(cy)}Q${f1(cx)} ${f1(cy)} ${f1(cx)} ${f1(vy)}`);
      continue;
    }
    for (const d of ds) {
      if (d === 'l') h[r]![2 * c] = k;
      else if (d === 'r') h[r]![2 * c + 1] = k;
      else if (d === 'u') v[c]![2 * r] = k;
      else v[c]![2 * r + 1] = k;
    }
  }
  for (let r = 0; r < height; r++) {
    const y = r * CELL_H + CELL_H / 2;
    for (let c = 0; c < 2 * width;) {
      const k = h[r]![c];
      if (k === null || k === undefined) {
        c++;
        continue;
      }
      const start = c;
      while (c < 2 * width && h[r]![c] === k) c++;
      addPath(k, `M${f1((start * CELL_W) / 2)} ${f1(y)}H${f1((c * CELL_W) / 2)}`);
    }
  }
  for (let c = 0; c < width; c++) {
    const x = c * CELL_W + CELL_W / 2;
    for (let r = 0; r < 2 * height;) {
      const k = v[c]![r];
      if (k === null || k === undefined) {
        r++;
        continue;
      }
      const start = r;
      while (r < 2 * height && v[c]![r] === k) r++;
      addPath(k, `M${f1(x)} ${f1((start * CELL_H) / 2)}V${f1((r * CELL_H) / 2)}`);
    }
  }

  // Boxes get a fill: a corner ┌ whose lines meet a ┐, a └ and a ┘
  const boxes: string[] = [];
  for (const [cell, ds] of dirs) {
    const [r, c] = cell.split(',').map(Number) as [number, number];
    if (grid[r]![c] !== '┌') continue;
    let c2 = c + 1;
    while (dirs.get(key(r, c2))?.has('r') && !(dirs.get(key(r, c2))!.has('d') && grid[r]![c2] === '┐')) c2++;
    let r2 = r + 1;
    while (dirs.get(key(r2, c))?.has('d') && grid[r2]![c] !== '└') r2++;
    if (at(r, c2) === '┐' && at(r2, c) === '└' && at(r2, c2) === '┘') {
      boxes.push(`<rect class="dg-b" x="${f1(c * CELL_W + CELL_W / 2)}" y="${f1(r * CELL_H + CELL_H / 2)}" `
        + `width="${f1((c2 - c) * CELL_W)}" height="${(r2 - r) * CELL_H}" rx="${f1(CELL_W / 2)}" ry="${(CELL_H / 2).toFixed(0)}"/>`);
    }
    void ds;
  }

  const shapes: string[] = [];
  for (const [r, c, d] of heads) {
    const cx = c * CELL_W + CELL_W / 2;
    const cy = r * CELL_H + CELL_H / 2;
    const s = 4.5;
    let points: string;
    if (d === 'r') {
      const tip = cx + CELL_W / 2;
      points = `${f1(tip)},${f1(cy)} ${f1(tip - 2 * s)},${f1(cy - s)} ${f1(tip - 2 * s)},${f1(cy + s)}`;
    } else if (d === 'l') {
      const tip = cx - CELL_W / 2;
      points = `${f1(tip)},${f1(cy)} ${f1(tip + 2 * s)},${f1(cy - s)} ${f1(tip + 2 * s)},${f1(cy + s)}`;
    } else if (d === 'd') {
      const tip = cy + CELL_H / 2 - 2;
      points = `${f1(cx)},${f1(tip)} ${f1(cx - s)},${f1(tip - 2 * s)} ${f1(cx + s)},${f1(tip - 2 * s)}`;
    } else {
      const tip = cy - CELL_H / 2 + 2;
      points = `${f1(cx)},${f1(tip)} ${f1(cx - s)},${f1(tip + 2 * s)} ${f1(cx + s)},${f1(tip + 2 * s)}`;
    }
    const k = color.get(key(r, c));
    shapes.push(`<polygon class="dg-h${k ? ' ' + k : ''}" points="${points}"/>`);
  }
  for (const [r, c] of dots) {
    shapes.push(`<circle class="dg-h" cx="${f1(c * CELL_W + CELL_W / 2)}" cy="${f1(r * CELL_H + CELL_H / 2)}" r="5"/>`);
  }

  // The rest is text: runs of characters, split where two spaces or a line part them
  const texts: string[] = [];
  const pills: string[] = [];
  for (let r = 0; r < height; r++) {
    const row = grid[r]!;
    for (let c = 0; c < width;) {
      if (row[c] === ' ' || used.has(key(r, c))) {
        c++;
        continue;
      }
      const start = c;
      while (c < width && !used.has(key(r, c))
        && !(row[c] === ' ' && (c + 1 >= width || row[c + 1] === ' ' || used.has(key(r, c + 1))))) c++;
      const run = row.slice(start, c).join('');
      // A state name sits on a label, the way the pages show one in text
      for (const m of run.matchAll(stateRx())) {
        const x = (start + m.index!) * CELL_W - 5;
        pills.push(`<rect class="dg-p ${STATES[m[1]!]}" x="${f1(x)}" y="${f1(r * CELL_H + 1)}" `
          + `width="${f1(m[1]!.length * CELL_W + 10)}" height="${CELL_H - 2}" rx="5"/>`);
      }
      const body = esc(run.replace(stateRx(), '\u0000$1\u0001'))
        .replace(/\u0000([A-Z_]+)\u0001/g, (_, name: string) => `<tspan class="dg-s ${STATES[name]}">${name}</tspan>`)
        .replaceAll('✓', '<tspan class="dg-ok">✓</tspan>')
        .replaceAll('✗', '<tspan class="dg-bad">✗</tspan>');
      const quiet = LABEL_RX.test(run.trim()) ? ' class="dg-a"' : '';
      texts.push(`<text${quiet} x="${f1(start * CELL_W)}" y="${f1(r * CELL_H + CELL_H * 0.68)}" textLength="${f1([...run].length * CELL_W)}" `
        + `lengthAdjust="spacingAndGlyphs">${body}</text>`);
    }
  }

  const lines = [...paths.entries()]
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([k, d]) => `<path class="dg-l${k ? ' ' + k : ''}" d="${d.join('')}"/>`)
    .join('');
  const w = width * CELL_W + 2 * MARGIN;
  const hgt = height * CELL_H;
  const label = rows
    .filter(r => r.trim())
    .map(r => r.trim().split(/\s+/).join(' '))
    .join(' ')
    .replace(/[─│┌┐└┘├┤┬┴┼▶►◀◄▼▲●]+/g, ' ')
    .trim()
    .split(/\s+/)
    .join(' ');
  return `<figure class="diagram"><svg viewBox="${-MARGIN} 0 ${f1(w)} ${hgt}" role="img" aria-label="${esc([...label].slice(0, 300).join(''))}" `
    + `style="max-width:${w.toFixed(0)}px;min-width:${Math.min(w, 560).toFixed(0)}px">`
    + `${boxes.join('')}${lines}${shapes.join('')}${pills.join('')}${texts.join('')}</svg></figure>\n`;
}

// ---------------------------------------------------------------------------------------------------------------------
// The site: its docs, their links and the problems found on the way

class Site {
  readonly docs: string;
  readonly out: string;
  readonly baseUrl: string;
  readonly warnings: string[] = [];
  readonly images = new Set<string>();
  groups: sitenav.NavGroup[];
  pages: sitenav.Page[];
  // The doc pages by where their .md file is in the repository: docs/Architecture.md, README.md
  byPath: Map<string, sitenav.Page>;
  readonly drawn: Map<string, Map<string, string>>;
  private readonly headingIds = new Map<string, Set<string>>();

  constructor(readonly root: string, baseUrl: string, readonly lenient: boolean) {
    this.docs = join(root, 'docs');
    this.out = join(root, 'site', 'docs');
    this.baseUrl = baseUrl.replace(/\/+$/, '');
    this.groups = sitenav.load(join(root, NAV));
    this.pages = sitenav.pages(this.groups);
    this.byPath = sitenav.pageByPath(this.groups);

    const missing = new Set(this.pages.filter(p => !isFile(join(this.docs, p.file))).map(p => p.file));
    for (const name of missing) {
      this.problem(`${NAV} lists ${name}, but there is no ${sitenav.repoPath(name)}`, 'the page is left out');
    }
    if (missing.size) {
      this.groups = this.groups
        .map(group => ({ ...group, items: group.items.filter(item => !sitenav.isDoc(item) || !missing.has(item.file)) }))
        .filter(group => group.items.length);
      this.pages = sitenav.pages(this.groups);
      this.byPath = sitenav.pageByPath(this.groups);
      if (!this.pages.length) throw new BuildError(`${NAV}: none of its docs is in docs/`);
    }
    for (const name of readdirSync(this.docs).sort()) {
      if (name.endsWith('.md') && !this.byPath.has(`docs/${name}`)) {
        this.problem(`docs/${name} is not in ${NAV}: add it there, so the site shows it`, 'the doc is left out');
      }
    }
    this.drawn = this.loadDrawn();
  }

  /**
   * Something the build can't turn into a working page. It fails the build, or with --lenient is a warning, and the
   * caller goes on with the fallback it names.
   */
  problem(message: string, fallback: string) {
    if (!this.lenient) throw new BuildError(message);
    this.warnings.push(`${message} (${fallback})`);
  }

  /**
   * Where a link of a doc leads on the site. A doc of docs-nav.yml becomes its page, any other file of the repository
   * its page on GitHub. A link to a file or a heading that doesn't exist fails the build. A relative link is read from
   * the directory of the doc it is in, as GitHub reads it.
   */
  link(href: string, where: string): string {
    if (hasScheme(href) || href.startsWith('//') || href.startsWith('#')) return href;
    const [path, fragment] = partition(href, '#');
    const target = normalize(join(dirname(where), unquote(path)));
    const full = join(this.root, target);
    const anchor = fragment ? `#${fragment}` : '';
    if (target.startsWith('..') || !existsSync(full)) {
      this.problem(`${where}: the link to "${href}" leads to ${target}, which does not exist`, 'linked on GitHub');
      return `${REPO}/blob/main/${quote(target)}${anchor}`;
    }
    const doc = this.byPath.get(target);
    if (doc) return `${doc.slug}.html${anchor}`;
    if (dirname(target) === 'docs' && target.endsWith('.md')) {
      this.problem(`${where}: the link to "${href}" leads to a doc that is not in ${NAV}`, 'linked on GitHub');
    } else if (fragment && target.endsWith('.md') && !this.markdownIds(full).has(fragment)) {
      this.problem(`${where}: ${target} has no heading "#${fragment}"`, 'linked as it is');
    }
    const kind = isDir(full) ? 'tree' : 'blob';
    return `${REPO}/${kind}/main/${quote(target)}${anchor}`;
  }

  private markdownIds(path: string): Set<string> {
    if (!this.headingIds.has(path)) this.headingIds.set(path, markdownHeadingIds(path));
    return this.headingIds.get(path)!;
  }

  /**
   * diagrams.yml: for each doc, the hash of a block and the picture drawn from it.
   */
  private loadDrawn(): Map<string, Map<string, string>> {
    // Every value a string: a hash such as 12345e10 is not a number
    const entries = (parseYaml(readFileSync(DRAWN_LIST, 'utf8'), { schema: 'failsafe' }) ?? []) as Record<string, string>[];
    const where = relative(this.root, DRAWN_LIST);
    const drawn = new Map<string, Map<string, string>>();
    for (const entry of entries) {
      const { doc = '', block = '', svg = '' } = entry;
      if (!this.byPath.has(sitenav.repoPath(doc))) {
        this.problem(`${where}: "${doc}" is not a doc in ${NAV}`, 'the entry is skipped');
      } else if (!svg || !isFile(join(DRAWN_DIR, svg))) {
        this.problem(`${where}: ${svg} is not in ${relative(this.root, DRAWN_DIR)}/`, 'the block is drawn from its text');
      } else {
        (drawn.get(doc) ?? drawn.set(doc, new Map()).get(doc)!).set(block, svg);
      }
    }
    return drawn;
  }

  /**
   * The SVG of a diagram drawn by hand, to be put into the page as it is.
   */
  drawing(name: string): string | null {
    const svg = readFileSync(join(DRAWN_DIR, name), 'utf8').trim();
    const m = /viewBox="[-\d.]+ [-\d.]+ ([\d.]+)/.exec(svg);
    if (!svg.startsWith('<svg') || !m) {
      this.problem(`${relative(this.root, DRAWN_DIR)}/${name}: an <svg> element with a viewBox`, 'the block is drawn from its text');
      return null;
    }
    const width = Number(m[1]);
    // Sized like the generated ones: no wider than drawn, scrolling rather than shrinking past a readable size
    return svg.replace('<svg ', `<svg style="max-width:${width.toFixed(0)}px;min-width:${Math.min(width, 600).toFixed(0)}px" `);
  }

  image(src: string, where: string): string {
    if (hasScheme(src)) return src;
    const target = normalize(join(dirname(where), unquote(src)));
    if (!target.startsWith('docs/') || !isFile(join(this.root, target))) {
      this.problem(`${where}: the image "${src}" is not a file in docs/`, 'left as it is');
      return src;
    }
    this.images.add(target);
    return quote(relative('docs', target));
  }
}

// ---------------------------------------------------------------------------------------------------------------------
// One doc

/**
 * The value of an attribute of a token, or an empty string.
 */
function attr(token: Token, name: string): string {
  return String(token.attrGet(name) ?? '');
}

/**
 * What the build notes on a fence token for its renderer.
 */
interface FenceMeta {
  skip?: boolean;
  tabs?: Tab[];
  drawn?: string;
  diagram?: boolean;
}

function buildMarkdown(): MarkdownIt {
  const md = markdownIt('commonmark', { html: false }).enable(['table', 'strikethrough']);
  const rules = md.renderer.rules;

  rules.fence = (tokens, idx) => {
    const token = tokens[idx]!;
    const meta: FenceMeta = token.meta ?? {};
    if (meta.skip) return '';
    if (meta.tabs) return tabbedCodeBlock(meta.tabs);
    if (meta.drawn) return `<figure class="diagram drawn">${meta.drawn}</figure>\n`;
    if (meta.diagram) return diagram(token.content);
    return codeBlock(token.content, token.info);
  };
  rules.code_block = (tokens, idx) => codeBlock(tokens[idx]!.content, '');

  rules.code_inline = (tokens, idx) => {
    const content = tokens[idx]!.content;
    if (content in STATES) return `<span class="st ${STATES[content]}">${content}</span>`;
    // A short token never breaks (the CSS keeps <code> on one line). A long one, kolbasa_queue_message_age_seconds,
    // may break after an underscore, a slash or a dot, and nowhere else. <wbr> copies as nothing
    if (content.length <= LONG_CODE) return `<code>${esc(content)}</code>`;
    return `<code class="long">${esc(content).replace(/([_/.])(?=.)/g, '$1<wbr>')}</code>`;
  };

  rules.heading_open = (tokens, idx) => {
    const token = tokens[idx]!;
    return `<${token.tag} id="${esc(attr(token, 'id'))}">`;
  };
  rules.heading_close = (tokens, idx) => {
    const token = tokens[idx]!;
    let anchor = '';
    if (token.tag === 'h2') {
      const id = esc(attr(tokens[idx - 2]!, 'id'));
      anchor = `<a class="anchor" href="#${id}" aria-label="Link to this section">#</a>`;
    }
    return `${anchor}</${token.tag}>\n`;
  };

  // A table scrolls within its wrap rather than widen the page; one marked as cards becomes cards on a phone
  rules.table_open = (tokens, idx) => {
    const cards = (tokens[idx]!.meta as TableMeta | null)?.cards;
    return `<div class="table-wrap"><table${cards ? ' class="cards"' : ''}>\n`;
  };
  rules.table_close = () => '</table></div>\n';
  rules.blockquote_open = () => '<blockquote class="callout">\n';
  return md;
}

const STATE_CELL = new RegExp(`^(${STATE_NAMES})(\\s*\\+\\s*(${STATE_NAMES}))*$`);

/**
 * Shows a table cell of nothing but state names, `READY` or `SCHEDULED + READY`, as state labels, as if each name
 * were written as inline code.
 */
function labelStateCells(tokens: Token[]) {
  tokens.forEach((token, i) => {
    if (token.type !== 'inline' || i === 0 || tokens[i - 1]!.type !== 'td_open') return;
    const only = token.children?.length === 1 ? token.children[0]! : null;
    if (!only || only.type !== 'text' || !STATE_CELL.test(only.content.trim())) return;
    const names = only.content.match(/[A-Z_]+/g) ?? [];
    only.type = 'html_inline';
    only.content = names.map(n => `<span class="st ${STATES[n]}">${n}</span>`).join(' + ');
  });
}

// Inline code longer than this may break; shorter stays on one line
const LONG_CODE = 24;
// A table with this many columns, or with a cell this long, becomes cards on a phone; any other stays a table
const CARD_COLUMNS = 4;
const CARD_CELL = 60;
// A first column whose cells are all this short doesn't wrap
const SHORT_CELL = 24;

interface TableMeta {
  cards: boolean;
}

/**
 * What a reader sees of a cell, as plain text.
 */
function cellText(inline: Token | undefined): string {
  return (inline?.children ?? [])
    .map(c => (c.type === 'html_inline' ? c.content.replace(/<[^>]+>/g, '') : c.type === 'text' || c.type === 'code_inline' ? c.content : ''))
    .join('')
    .trim();
}

/**
 * Marks up the tables of a doc for the page. A table with many columns or long cells becomes cards on a phone: every
 * cell gets its column's name in data-label, which the CSS shows above the value. A cell of nothing but inline code
 * gets the class "code", shown as monospace text without a plate. A column of numbers is aligned right, and a first
 * column of short names doesn't wrap.
 */
function prepareTables(tokens: Token[]) {
  for (let start = 0; start < tokens.length; start++) {
    if (tokens[start]!.type !== 'table_open') continue;
    let end = start;
    while (tokens[end]!.type !== 'table_close') end++;

    const headers: Token[] = [];
    const cells: { open: Token; inline: Token; col: number; text: string }[] = [];
    let col = 0;
    for (let i = start; i < end; i++) {
      const t = tokens[i]!;
      if (t.type === 'tr_open') col = 0;
      else if (t.type === 'th_open') headers.push(t);
      else if (t.type === 'td_open') {
        const inline = tokens[i + 1]!;
        cells.push({ open: t, inline, col: col++, text: cellText(inline) });
      }
    }
    const labels = headers.map(th => cellText(tokens[tokens.indexOf(th) + 1]));

    const cards = headers.length >= CARD_COLUMNS || cells.some(c => c.text.length > CARD_CELL);
    tokens[start]!.meta = { cards } satisfies TableMeta;

    const column = (n: number) => cells.filter(c => c.col === n);
    for (let n = 0; n < headers.length; n++) {
      const values = column(n).filter(c => c.text);
      if (values.length && values.every(c => /^[-+]?\d[\d\s.,_]*%?$/.test(c.text))) {
        headers[n]!.attrJoin('class', 'num');
        values.forEach(c => c.open.attrJoin('class', 'num'));
      }
    }
    if (column(0).every(c => c.text.length <= SHORT_CELL)) column(0).forEach(c => c.open.attrJoin('class', 'nw'));

    for (const cell of cells) {
      const parts = cell.inline.children ?? [];
      const code = parts.some(p => p.type === 'code_inline')
        && parts.every(p => p.type === 'code_inline' || (p.type === 'text' && /^[\s,;/+|]*$/.test(p.content)));
      if (code) cell.open.attrJoin('class', 'code');
      if (cards) cell.open.attrSet('data-label', labels[cell.col] ?? '');
    }
  }
}

/**
 * Where the section of the h2 at start ends: at the next h1 or h2.
 */
function sectionEnd(tokens: Token[], start: number): number {
  let i = start + 3;
  while (i < tokens.length && !(tokens[i]!.type === 'heading_open' && ['h1', 'h2'].includes(tokens[i]!.tag))) i++;
  return i;
}

interface RenderedDoc {
  title: string;
  lede: string;
  ledeText: string;
  body: string;
  headings: { tag: string; id: string; text: string }[];
}

function renderDoc(site: Site, md: MarkdownIt, page: sitenav.Page): RenderedDoc {
  // The doc's path in the repository: the name in a message, and the directory its links are read from
  const where = sitenav.repoPath(page.file);
  const tokens = md.parse(readFileSync(join(site.docs, page.file), 'utf8'), {});
  labelStateCells(tokens);
  prepareTables(tokens);

  // Heading ids first, over all headings in their order, as GitHub counts them
  const slugger = new Slugger();
  tokens.forEach((t, i) => {
    if (t.type === 'heading_open') t.attrSet('id', slugger.slug(inlineText(tokens[i + 1])));
  });

  // The first h1 is the title, and a paragraph right after it the lede. Whatever comes before it, the badges at the
  // top of README.md, is for GitHub only
  let h1 = tokens.findIndex(t => t.type === 'heading_open' && t.tag === 'h1');
  if (h1 > 0) {
    tokens.splice(0, h1);
    h1 = 0;
  }
  let ledeTokens: Token[] = [];
  let title: string;
  if (h1 < 0) {
    site.problem(`${where}: no "# Title" heading`, `titled "${page.title}"`);
    title = page.title;
  } else {
    title = page.heading ?? inlineText(tokens[h1 + 1]);
    tokens.splice(h1, 3);
    if (tokens[h1]?.type === 'paragraph_open') ledeTokens = tokens.splice(h1, 3);
  }

  // The doc's own table of contents, as the page has one on the right, and the sections docs-nav.yml leaves out
  const skip = new Set(['table of contents', ...page.skip.map(s => s.trim().toLowerCase())]);
  for (let i = 0; i < tokens.length;) {
    const t = tokens[i]!;
    if (t.type === 'heading_open' && t.tag === 'h2' && skip.has(inlineText(tokens[i + 1]).trim().toLowerCase())) {
      tokens.splice(i, sectionEnd(tokens, i) - i);
    } else {
      i++;
    }
  }

  // Links and images, in the lede and the body alike
  for (const t of [...ledeTokens, ...tokens]) {
    const children = t.children ?? [];
    children.forEach((child, n) => {
      if (child.type === 'link_open') {
        const href = site.link(attr(child, 'href'), where);
        child.attrSet('href', href);
        // "[Message IDs.md](Message%20IDs.md)" reads "Message IDs" on the site
        if (!/^[a-z]+:/.test(href)) {
          let k = n + 1;
          while (k < children.length && children[k]!.type !== 'link_close') k++;
          const last = k - 1 > n ? children[k - 1]! : null;
          if (last?.type === 'text' && last.content.endsWith('.md')) last.content = last.content.slice(0, -3);
        }
      } else if (child.type === 'image') {
        child.attrSet('src', site.image(attr(child, 'src'), where));
      }
    });
  }

  // Code: neighboring Kotlin and Java blocks share a box, box-drawing blocks are diagrams, drawn by hand or here
  const drawn = site.drawn.get(page.file) ?? new Map<string, string>();
  const diagramBlocks: string[] = [];
  const used = new Set<string>();
  tokens.forEach((t, i) => {
    t.meta ??= {};
    if (t.type !== 'fence' || t.meta.skip) return;
    const lang = fenceLang(t.info);
    if (UNSUPPORTED_DIAGRAMS.has(lang)) {
      site.problem(`${where}: a "${lang}" diagram; docs-to-site.ts can only draw diagrams made of box-drawing `
        + 'characters, in a code block without a language', 'shown as code');
      return;
    }
    const hash = blockHash(t.content);
    if (!lang && drawn.has(hash)) {
      used.add(hash);
      const svg = site.drawing(drawn.get(hash)!);
      if (svg) {
        t.meta.drawn = svg;
        return;
      }
    }
    if (!lang && isDiagram(t.content)) {
      diagramBlocks.push(`line ${t.map![0] + 1}: ${hash}`);
      t.meta.diagram = true;
      return;
    }
    const next = tokens[i + 1];
    if (next?.type === 'fence' && next.level === t.level) {
      const nextLang = fenceLang(next.info);
      if ((lang === 'kotlin' && nextLang === 'java') || (lang === 'java' && nextLang === 'kotlin')) {
        const tabs: Tab[] = [[t.content.replace(/\n+$/, ''), lang], [next.content.replace(/\n+$/, ''), nextLang]];
        t.meta.tabs = tabs.sort((a, b) => Number(a[1] !== 'kotlin') - Number(b[1] !== 'kotlin'));
        next.meta = { ...next.meta, skip: true };
      }
    }
  });

  for (const [block, name] of drawn) {
    if (used.has(block)) continue;
    site.problem(`${where} has no block ${block}, the one diagrams/${name} is drawn from: it changed or went away. `
      + "Redraw the picture to match the block (draw-diagrams.ts), then put the block's new hash into "
      + `diagrams/diagrams.yml. The diagram blocks of this doc now: ${diagramBlocks.join(', ') || 'none'}`,
    'the block is drawn from its text');
  }

  const body = md.renderer.render(tokens, md.options, {});
  const lede = ledeTokens.length ? md.renderer.render(ledeTokens, md.options, {}) : '';
  let ledeText = ledeTokens.length ? inlineText(ledeTokens[1]) : '';
  if (!ledeText) {
    const first = tokens.findIndex(t => t.type === 'paragraph_open');
    ledeText = first >= 0 ? inlineText(tokens[first + 1]) : title;
  }
  const headings = tokens.flatMap((t, i) => t.type === 'heading_open'
    ? [{ tag: t.tag, id: attr(t, 'id'), text: inlineText(tokens[i + 1]) }] : []);
  return { title, lede, ledeText, body, headings };
}

// ---------------------------------------------------------------------------------------------------------------------
// The page around a doc

function description(text: string, limit = 200): string {
  text = text.trim().split(/\s+/).join(' ');
  if (text.length <= limit) return text;
  const cut = text.slice(0, limit);
  const end = cut.lastIndexOf('. ');
  return end > 60 ? cut.slice(0, end + 1) : cut.slice(0, cut.lastIndexOf(' ')) + '…';
}

function pageHtml(site: Site, page: sitenav.Page, doc: RenderedDoc, search: string): string {
  const index = site.pages.findIndex(p => p.slug === page.slug);
  const prev = site.pages[index - 1];
  const next = site.pages[index + 1];
  const first = site.pages[0]!;

  const groups = site.groups.map(group => {
    const items = group.items.map(item => {
      if (!sitenav.isDoc(item)) return `<li><a href="../${esc(item.href)}">${esc(item.title)}</a></li>`;
      const current = item.slug === page.slug ? ' aria-current="page"' : '';
      return `<li><a href="${esc(item.slug)}.html"${current}>${esc(item.title)}</a></li>`;
    });
    return { name: group.name, items: items.join('') };
  });
  const side = groups.map(g => `<span class="k">${esc(g.name)}</span><ul>${g.items}</ul>`).join('');
  const sideMobile = groups.map(g => g.items).join('');
  const tocHtml = doc.headings.filter(h => h.tag === 'h2')
    .map(({ id, text }) => `<li><a href="#${esc(id)}">${esc(text)}</a></li>`).join('');
  let pager = '';
  if (prev || next) {
    pager = '<div class="pager" role="navigation" aria-label="Previous and next">';
    pager += prev ? `<a href="${esc(prev.slug)}.html"><span>Previous</span><b>${esc(prev.title)}</b></a>` : '<span></span>';
    pager += next ? `<a class="next" href="${esc(next.slug)}.html"><span>Next</span><b>${esc(next.title)}</b></a>` : '';
    pager += '</div>';
  }

  return fill(TEMPLATE, {
    title: esc(`${doc.title} · kolbasa docs`),
    description: esc(description(doc.ledeText)),
    url: esc(`${site.baseUrl}/docs/${page.slug}.html`),
    image: esc(`${site.baseUrl}/og.png`),
    first: esc(first.slug),
    group: esc(page.group),
    h1: esc(doc.title),
    lede: doc.lede.replace('<p>', '<p class="lede">'),
    body: doc.body,
    pager,
    side,
    side_mobile: sideMobile,
    edit: esc(`${REPO}/blob/main/${quote(sitenav.repoPath(page.file))}`),
    toc: tocHtml ? `<span class="k">On this page</span><ul id="toc">${tocHtml}</ul>` : '',
    toc_mobile: tocHtml ? `<details name="browse"><summary>On this page</summary><ul>${tocHtml}</ul></details>` : '',
    search,
  });
}

/**
 * Puts the values into the {{name}} places of the template.
 */
function fill(template: string, values: Record<string, string>): string {
  return template.replace(/\{\{(\w+)\}\}/g, (_, name: string) => {
    if (!(name in values)) throw new BuildError(`docs-page.html: no value for {{${name}}}`);
    return values[name]!;
  });
}

const REDIRECT = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>kolbasa docs</title>
<meta http-equiv="refresh" content="0; url={{first}}.html">
<link rel="canonical" href="{{first}}.html">
</head>
<body>
<p><a href="{{first}}.html">kolbasa docs</a></p>
</body>
</html>
`;

// ---------------------------------------------------------------------------------------------------------------------
// Every link of the site

/**
 * Every .html file under dir, as a path that starts with dir.
 */
function htmlFiles(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap(entry => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) return htmlFiles(path);
    return entry.name.endsWith('.html') ? [path] : [];
  });
}

/**
 * Checks every relative link and anchor of every page in siteDir. Links built by a script ("${...}") are skipped.
 */
function checkLinks(siteDir: string): string[] {
  const files = new Map(htmlFiles(siteDir).map(path => [normalize(path), readFileSync(path, 'utf8')]));
  const ids = new Map([...files].map(([path, text]) => [path, new Set([...text.matchAll(/\sid="([^"]+)"/g)].map(m => m[1]!))]));

  const errors: string[] = [];
  for (const [path, text] of [...files].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
    const rel = relative(siteDir, path);
    for (const [, href] of text.matchAll(/\s(?:href|src)="([^"]*)"/g)) {
      if (!href || href.includes('$') || hasScheme(href) || href.startsWith('//')) continue;
      const [beforeFragment, fragment] = partition(href, '#');
      const [urlPath] = partition(beforeFragment, '?');
      let target = path;
      if (urlPath) {
        target = normalize(join(dirname(path), unquote(urlPath)));
        if (isDir(target)) target = join(target, 'index.html');
        if (!existsSync(target)) {
          errors.push(`${rel}: "${href}" leads to a file that does not exist`);
          continue;
        }
      }
      if (fragment && ids.has(target) && !ids.get(target)!.has(fragment)) {
        errors.push(`${rel}: "${href}" leads to an anchor that does not exist`);
      }
    }
  }
  return errors;
}

// ---------------------------------------------------------------------------------------------------------------------

function main() {
  const { values: args } = parseArgs({
    options: {
      'base-url': { type: 'string', default: DEFAULT_BASE_URL },
      'repo-root': { type: 'string', default: resolve(SCRIPTS, '..', '..') },
      lenient: { type: 'boolean', default: false },
      help: { type: 'boolean', short: 'h', default: false },
    },
  });
  if (args.help) {
    console.log('Usage: bun docs-to-site.ts [--base-url URL] [--repo-root DIR] [--lenient]\n\n'
      + '  --base-url URL   the address of the site, for og:url and og:image\n'
      + '  --repo-root DIR  the root of the repository; by default the one this script is in\n'
      + '  --lenient        build what can be built: report a broken link or doc as a warning, not a failure');
    return;
  }

  let site: Site;
  try {
    site = new Site(resolve(args['repo-root']), args['base-url'], args.lenient);
    const md = buildMarkdown();
    rmSync(site.out, { recursive: true, force: true });
    mkdirSync(site.out, { recursive: true });

    const docs = site.pages.map(page => ({ page, doc: renderDoc(site, md, page) }));
    // Keep search local. The link checker validates these destinations along with the sidebar and article.
    const search = docs.map(({ page, doc }) => {
      const url = esc(page.slug) + '.html';
      const title = esc(page.title);
      return `<a href="${url}">${title}</a>` + doc.headings.map(({ id, text }) =>
        `<a href="${url}#${esc(id)}"><small>${title}</small>${esc(text)}</a>`).join('');
    }).join('');
    for (const { page, doc } of docs) {
      writeFileSync(join(site.out, `${page.slug}.html`), pageHtml(site, page, doc, search));
    }
    writeFileSync(join(site.out, 'index.html'), fill(REDIRECT, { first: esc(site.pages[0]!.slug) }));
    for (const image of [...site.images].sort()) {
      const target = join(site.out, relative('docs', image));
      mkdirSync(dirname(target), { recursive: true });
      copyFileSync(join(site.root, image), target);
    }

    const errors = checkLinks(join(site.root, 'site'));
    if (errors.length && !site.lenient) throw new BuildError('broken links:\n  ' + errors.join('\n  '));
    site.warnings.push(...errors.map(e => `broken link: ${e}`));
  } catch (e) {
    if (e instanceof BuildError || e instanceof sitenav.NavError) {
      console.error(`docs-to-site: ${e.message}`);
      process.exit(1);
    }
    throw e;
  }

  // In a workflow run, a ::warning:: line becomes an annotation on the run's summary page
  const prefix = process.env.GITHUB_ACTIONS ? '::warning::' : 'warning: ';
  for (const warning of site.warnings) console.log(`${prefix}docs-to-site: ${warning}`);
  const problems = site.warnings.length ? `, ${site.warnings.length} problems left as warnings` : '';
  console.log(`docs-to-site: ${site.pages.length} pages in site/docs, links checked${problems}`);
}

main();
