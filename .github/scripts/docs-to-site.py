#!/usr/bin/env python3
"""
Builds the documentation pages of the site from docs/*.md, then checks every link of the site.

site/docs-nav.yml says which docs become pages, in which groups and in which order. Every page goes to
site/docs/<slug>.html and is self-contained, like the other pages of the site. The diagrams drawn in the docs with
box-drawing characters become SVG here, at build time, in the colors of the site. A few are drawn by hand instead:
.github/scripts/diagrams/diagrams.yml says which block each of them replaces, so the docs themselves carry nothing for
the site.

The build fails on anything it can't turn into a working page: a doc that docs-nav.yml doesn't list, a link to a file or
a heading that doesn't exist, a diagram language it can't draw, a block whose drawing wasn't redrawn. The last step
checks the links of all pages of the site, the hand-written ones included.

With --lenient each of those is a warning instead, and the page gets the closest thing that works: a link to the file
on GitHub, the diagram drawn from its block, a code block. The workflow builds a pull request strictly, so a problem is
fixed before the merge, and a deploy leniently, so a doc pushed with a problem never keeps the site from updating.
A broken docs-nav.yml or template fails either way: then there is no site to build.

Usage: docs-to-site.py [--base-url URL] [--repo-root DIR] [--lenient]
"""

import argparse
import hashlib
import html
import os
import re
import shutil
import sys
from urllib.parse import quote, unquote, urlsplit

import yaml
from markdown_it import MarkdownIt
from pygments.lexers import get_lexer_by_name
from pygments.token import Token
from pygments.util import ClassNotFound

import sitenav

REPO = sitenav.REPO
DEFAULT_BASE_URL = 'https://vgv.github.io/kolbasa'

# Inline code with one of these names becomes a colored state label
STATES = {
    'SCHEDULED': 'sched', 'READY': 'ready', 'IN_FLIGHT': 'flight', 'RETRY': 'retry', 'DEAD': 'dead', 'COMPLETED': 'done',
}

# The name shown in a code block's header, and the Pygments lexer for it
LANGUAGES = {
    'kotlin': ('Kotlin', 'kotlin'), 'kt': ('Kotlin', 'kotlin'),
    'java': ('Java', 'java'),
    'sql': ('SQL', 'postgresql'),
    'yaml': ('YAML', 'yaml'), 'yml': ('YAML', 'yaml'),
    'sh': ('Shell', 'bash'), 'shell': ('Shell', 'bash'), 'bash': ('Shell', 'bash'), 'console': ('Shell', 'bash'),
    'xml': ('XML', 'xml'),
    'groovy': ('Groovy', 'groovy'),
    'properties': ('Properties', 'properties'),
    'promql': ('PromQL', 'promql'),
    'json': ('JSON', 'json'),
}

# Which docs become pages, in which groups and order
NAV = os.path.join('site', 'docs-nav.yml')

# The diagrams drawn by hand, and which block of which doc each one replaces
DRAWN_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'diagrams')
DRAWN_LIST = os.path.join(DRAWN_DIR, 'diagrams.yml')


def block_hash(code):
    """
    What diagrams.yml calls a block by: the start of the SHA-256 of its text.
    """
    return hashlib.sha256(code.encode('utf-8')).hexdigest()[:8]

# Diagram languages that need a renderer this build doesn't have
UNSUPPORTED_DIAGRAMS = {'mermaid', 'plantuml', 'dot', 'graphviz'}


class BuildError(Exception):
    pass


def esc(text):
    return html.escape(text, quote=True)


# ----------------------------------------------------------------------------------------------------------------------
# Heading ids, the same as GitHub makes them, so an anchor in a .md link works on the site too

def github_slug(text):
    text = text.strip().lower()
    text = ''.join(c for c in text if c.isalnum() or c in ' -_')
    return text.replace(' ', '-')


class Slugger:
    """
    Unique ids within one document: a repeated heading gets -1, -2 and so on, as github-slugger does it.
    """

    def __init__(self):
        self.occurrences = {}

    def slug(self, text):
        original = slug = github_slug(text)
        while slug in self.occurrences:
            self.occurrences[original] += 1
            slug = f'{original}-{self.occurrences[original]}'
        self.occurrences[slug] = 0
        return slug


def inline_text(token):
    """
    The plain text of an inline token: what a reader sees, without the Markdown.
    """
    parts = []
    for child in token.children or []:
        if child.type in ('text', 'code_inline'):
            parts.append(child.content)
        elif child.type in ('softbreak', 'hardbreak'):
            parts.append(' ')
    return ''.join(parts)


def markdown_heading_ids(path):
    """
    The ids GitHub gives the headings of a Markdown file: what an anchor in a link to it may name.
    """
    with open(path, encoding='utf-8') as f:
        tokens = MarkdownIt('commonmark').enable('table').parse(f.read())
    slugger = Slugger()
    return {slugger.slug(inline_text(tokens[i + 1])) for i, t in enumerate(tokens) if t.type == 'heading_open'}


# ----------------------------------------------------------------------------------------------------------------------
# Code

def highlight(code, lexer_name):
    """
    Code as HTML with the token classes of the site, the same as on the landing page: tk-k keywords, tk-s strings,
    tk-c comments, tk-a annotations, tk-n numbers, tk-t types, tk-f called functions, tk-p properties and named
    arguments. Shell gets its own: the command, its flags, the addresses.
    """
    if lexer_name == 'bash':
        return shell(code)
    try:
        lexer = get_lexer_by_name(lexer_name, stripnl=False, ensurenl=False)
    except ClassNotFound:
        return esc(code)
    tokens = list(lexer.get_tokens(code))

    def neighbor(i, step):
        """
        The value of the nearest token before or after i that isn't whitespace.
        """
        i += step
        while 0 <= i < len(tokens) and not tokens[i][1].strip():
            i += step
        return tokens[i][1] if 0 <= i < len(tokens) else ''

    out = []
    for i, (ttype, value) in enumerate(tokens):
        cls = None
        if ttype in Token.Comment:
            cls = 'c'
        elif ttype in Token.Literal.String:
            cls = 's'
        elif ttype in Token.Name.Decorator:
            cls = 'a'
        elif ttype in Token.Keyword.Type or ttype in Token.Name.Class or ttype in Token.Name.Builtin.Type:
            cls = 't'
        elif ttype in Token.Keyword or ttype in Token.Operator.Word:
            cls = 'k'
        elif ttype in Token.Literal.Number:
            cls = 'n'
        elif ttype in Token.Name.Function:
            cls = 'f'
        elif ttype in Token.Name.Tag:
            # A key in YAML, an element in XML
            cls = 'p' if lexer_name == 'yaml' else 'k'
        elif ttype in Token.Name.Attribute or ttype in Token.Name.Property:
            cls = 'p'
        elif ttype in Token.Name:
            after, before = neighbor(i, 1), neighbor(i, -1)
            if value[:1].isupper():
                cls = 't'
            elif after.startswith('('):
                cls = 'f'
            elif before.endswith('.') or (after.startswith('=') and not after.startswith('==') and before in ('(', ',')):
                cls = 'p'
        out.append(f'<span class="tk-{cls}">{esc(value)}</span>' if cls else esc(value))
    return ''.join(out)


def shell(code):
    """
    A shell session as HTML: the command of each line, its flags and the addresses in it, as on the landing page.
    """
    lines, continued = [], False
    for line in code.split('\n'):
        text = esc(line)
        if line.strip() and not line.lstrip().startswith('#'):
            # The line after one ending in a backslash goes on with the same command
            if not continued:
                text = re.sub(r'^(\s*)(\S+)', r'\1<span class="tk-f">\2</span>', text, count=1)
            text = re.sub(r'(\s)(-{1,2}[\w-]+)', r'\1<span class="tk-k">\2</span>', text)
            text = re.sub(r'(https?://\S+)', r'<span class="tk-s">\1</span>', text)
        elif line.strip():
            text = f'<span class="tk-c">{text}</span>'
        lines.append(text)
        continued = line.rstrip().endswith('\\')
    return '\n'.join(lines)


COPY_BUTTON = '<button class="copy" type="button" data-copy>Copy</button>'


def code_block(code, info):
    lang = (info or '').split()[0].lower() if info else ''
    name, lexer = LANGUAGES.get(lang, (lang.capitalize() if lang else 'Text', lang))
    body = highlight(code, lexer) if lexer else esc(code)
    return (f'<div class="codebox"><div class="codehead"><span class="lang">{esc(name)}</span>{COPY_BUTTON}</div>'
            f'<pre><code>{body}</code></pre></div>\n')


def tabbed_code_block(blocks):
    """
    Neighboring Kotlin and Java blocks: one box with a tab for each. The choice is shared with the landing page.
    """
    tabs, panes = [], []
    for n, (code, lang) in enumerate(blocks):
        name, lexer = LANGUAGES[lang]
        tabs.append(f'<button class="tab" role="tab" type="button" aria-selected="{"true" if n == 0 else "false"}" '
                    f'data-lang="{name}">{name}</button>')
        panes.append(f'<pre data-lang="{name}"{"" if n == 0 else " hidden"}><code>{highlight(code, lexer)}</code></pre>')
    return (f'<div class="codebox" data-tabs><div class="codehead" role="tablist">{"".join(tabs)}{COPY_BUTTON}</div>'
            f'{"".join(panes)}</div>\n')


# ----------------------------------------------------------------------------------------------------------------------
# Diagrams drawn with box-drawing characters, turned into SVG

LINE_CHARS = {
    '─': 'lr', '│': 'ud', '┌': 'rd', '┐': 'ld', '└': 'ru', '┘': 'lu',
    '├': 'udr', '┤': 'udl', '┬': 'lrd', '┴': 'lru', '┼': 'lrud',
}
HEADS = {'▶': 'r', '►': 'r', '◀': 'l', '◄': 'l', '▼': 'd', '▲': 'u'}
OPPOSITE = {'l': 'r', 'r': 'l', 'u': 'd', 'd': 'u'}
CELL_W, CELL_H, FONT = 8.4, 20, 14
# Room at the sides of a diagram: a state label reaches past the text it sits under
MARGIN = 6
STATE_RX = re.compile(r'\b(' + '|'.join(STATES) + r')\b')


def is_diagram(code):
    return any(c in LINE_CHARS for c in code)


# Where an arrow ends decides its color: a failed attempt is "bad", a finished message "ok"
OUTCOMES = {'retry': 'bad', 'dead': 'bad', 'done': 'ok'}
# Text that reads as an edge's label, send() or (timeout), is quieter than the names of things
LABEL_RX = re.compile(r'^\(.*\)$|\(\)')
STEP = {'l': (0, -1), 'r': (0, 1), 'u': (-1, 0), 'd': (1, 0)}
CORNERS = {'┌': 'rd', '┐': 'ld', '└': 'ru', '┘': 'lu'}


def diagram(code):
    rows = code.rstrip('\n').split('\n')
    while rows and not rows[0].strip():
        rows.pop(0)
    width = max(len(r) for r in rows)
    grid = [list(r.ljust(width)) for r in rows]
    height = len(grid)

    def at(r, c):
        return grid[r][c] if 0 <= r < height and 0 <= c < width else ' '

    def joins(r, c, direction):
        """
        Whether the cell at r, c has a line going in this direction.
        """
        return direction in LINE_CHARS.get(at(r, c), '')

    # Every cell's line pieces: the directions a line leaves it in
    dirs, heads, dots, used = {}, [], [], set()
    for r in range(height):
        for c in range(width):
            ch = grid[r][c]
            if ch in LINE_CHARS:
                dirs[(r, c)] = set(LINE_CHARS[ch])
            elif ch in HEADS:
                d = HEADS[ch]
                back = OPPOSITE[d]
                dr, dc = STEP[back]
                dirs[(r, c)] = {back} if joins(r + dr, c + dc, d) else set()
                heads.append((r, c, d))
            elif ch == '>' and joins(r, c - 1, 'r'):
                dirs[(r, c)] = {'l'}
                heads.append((r, c, 'r'))
            elif ch == '<' and joins(r, c + 1, 'l'):
                dirs[(r, c)] = {'r'}
                heads.append((r, c, 'l'))
            elif ch == '↑' and joins(r + 1, c, 'u'):
                dirs[(r, c)] = {'d'}
                heads.append((r, c, 'u'))
            elif ch == '↓' and joins(r - 1, c, 'd'):
                dirs[(r, c)] = {'u'}
                heads.append((r, c, 'd'))
            elif ch == '●':
                dots.append((r, c))
                used.add((r, c))
    used.update(dirs)

    # The state names in the text, with the cells they cover
    state_at = {}
    for r in range(height):
        for m in STATE_RX.finditer(''.join(grid[r])):
            for c in range(m.start(), m.end()):
                state_at[(r, c)] = STATES[m.group(1)]

    def target(r, c, d):
        """
        The state an arrowhead at r, c points at, if any: the name right after its tip, past a space or two.
        """
        dr, dc = STEP[d]
        for k in (1, 2, 3):
            cell = (r + dr * k, c + dc * k)
            if cell in state_at:
                return state_at[cell]
            if at(*cell) != ' ':
                return None
        return None

    # An arrow into RETRY, DEAD or COMPLETED takes that outcome's color, back along its line to where it branches off
    color = {}
    for r, c, d in heads:
        outcome = OUTCOMES.get(target(r, c, d))
        if not outcome:
            continue
        cell, came = (r, c), d
        while cell in dirs:
            color[cell] = outcome
            rest = dirs[cell] - {came}
            if len(rest) != 1 or len(dirs[cell]) > 2 and cell != (r, c):
                break
            out = rest.pop()
            dr, dc = STEP[out]
            nxt = (cell[0] + dr, cell[1] + dc)
            if nxt not in dirs or len(dirs[nxt]) > 2:
                break
            cell, came = nxt, OPPOSITE[out]

    # Straight runs of half-cell pieces, one path per color; a box corner is a curve instead
    paths = {}
    h = [[None] * (2 * width) for _ in range(height)]
    v = [[None] * (2 * height) for _ in range(width)]
    for (r, c), ds in dirs.items():
        key = color.get((r, c), '')
        if grid[r][c] in CORNERS:
            x0, y0, cx, cy = c * CELL_W, r * CELL_H, c * CELL_W + CELL_W / 2, r * CELL_H + CELL_H / 2
            hx = x0 + CELL_W if 'r' in ds else x0
            vy = y0 + CELL_H if 'd' in ds else y0
            paths.setdefault(key, []).append(f'M{hx:.1f} {cy:.1f}Q{cx:.1f} {cy:.1f} {cx:.1f} {vy:.1f}')
            continue
        for d in ds:
            if d == 'l':
                h[r][2 * c] = key
            elif d == 'r':
                h[r][2 * c + 1] = key
            elif d == 'u':
                v[c][2 * r] = key
            else:
                v[c][2 * r + 1] = key
    for r in range(height):
        y, c = r * CELL_H + CELL_H / 2, 0
        while c < 2 * width:
            key = h[r][c]
            if key is None:
                c += 1
                continue
            start = c
            while c < 2 * width and h[r][c] == key:
                c += 1
            paths.setdefault(key, []).append(f'M{start * CELL_W / 2:.1f} {y:.1f}H{c * CELL_W / 2:.1f}')
    for c in range(width):
        x, r = c * CELL_W + CELL_W / 2, 0
        while r < 2 * height:
            key = v[c][r]
            if key is None:
                r += 1
                continue
            start = r
            while r < 2 * height and v[c][r] == key:
                r += 1
            paths.setdefault(key, []).append(f'M{x:.1f} {start * CELL_H / 2:.1f}V{r * CELL_H / 2:.1f}')

    # Boxes get a fill: a corner ┌ whose lines meet a ┐, a └ and a ┘
    boxes = []
    for (r, c), ds in dirs.items():
        if grid[r][c] != '┌':
            continue
        c2 = c + 1
        while (r, c2) in dirs and 'r' in dirs[(r, c2)] and not ('d' in dirs[(r, c2)] and grid[r][c2] == '┐'):
            c2 += 1
        r2 = r + 1
        while (r2, c) in dirs and 'd' in dirs[(r2, c)] and grid[r2][c] != '└':
            r2 += 1
        if at(r, c2) == '┐' and at(r2, c) == '└' and at(r2, c2) == '┘':
            boxes.append(f'<rect class="dg-b" x="{c * CELL_W + CELL_W / 2:.1f}" y="{r * CELL_H + CELL_H / 2:.1f}" '
                         f'width="{(c2 - c) * CELL_W:.1f}" height="{(r2 - r) * CELL_H}" rx="{CELL_W / 2:.1f}" ry="{CELL_H / 2:.0f}"/>')

    shapes = []
    for r, c, d in heads:
        cx, cy = c * CELL_W + CELL_W / 2, r * CELL_H + CELL_H / 2
        s = 4.5
        if d == 'r':
            tip = cx + CELL_W / 2
            points = f'{tip:.1f},{cy:.1f} {tip - 2 * s:.1f},{cy - s:.1f} {tip - 2 * s:.1f},{cy + s:.1f}'
        elif d == 'l':
            tip = cx - CELL_W / 2
            points = f'{tip:.1f},{cy:.1f} {tip + 2 * s:.1f},{cy - s:.1f} {tip + 2 * s:.1f},{cy + s:.1f}'
        elif d == 'd':
            tip = cy + CELL_H / 2 - 2
            points = f'{cx:.1f},{tip:.1f} {cx - s:.1f},{tip - 2 * s:.1f} {cx + s:.1f},{tip - 2 * s:.1f}'
        else:
            tip = cy - CELL_H / 2 + 2
            points = f'{cx:.1f},{tip:.1f} {cx - s:.1f},{tip + 2 * s:.1f} {cx + s:.1f},{tip + 2 * s:.1f}'
        key = color.get((r, c), '')
        shapes.append(f'<polygon class="dg-h{" " + key if key else ""}" points="{points}"/>')
    for r, c in dots:
        shapes.append(f'<circle class="dg-h" cx="{c * CELL_W + CELL_W / 2:.1f}" cy="{r * CELL_H + CELL_H / 2:.1f}" r="5"/>')

    # The rest is text: runs of characters, split where two spaces or a line part them
    texts, pills = [], []
    for r in range(height):
        c = 0
        while c < width:
            if grid[r][c] == ' ' or (r, c) in used:
                c += 1
                continue
            start = c
            while c < width and (r, c) not in used and not (grid[r][c] == ' ' and (c + 1 >= width or grid[r][c + 1] == ' ' or (r, c + 1) in used)):
                c += 1
            run = ''.join(grid[r][start:c])
            # A state name sits on a label, the way the pages show one in text
            for m in STATE_RX.finditer(run):
                x = (start + m.start()) * CELL_W - 5
                pills.append(f'<rect class="dg-p {STATES[m.group(1)]}" x="{x:.1f}" y="{r * CELL_H + 1:.1f}" '
                             f'width="{len(m.group(1)) * CELL_W + 10:.1f}" height="{CELL_H - 2}" rx="5"/>')
            body = STATE_RX.sub(lambda m: f'\0{m.group(1)}\1', run)
            body = esc(body)
            body = re.sub('\0([A-Z_]+)\1', lambda m: f'<tspan class="dg-s {STATES[m.group(1)]}">{m.group(1)}</tspan>', body)
            body = body.replace('✓', '<tspan class="dg-ok">✓</tspan>').replace('✗', '<tspan class="dg-bad">✗</tspan>')
            quiet = ' class="dg-a"' if LABEL_RX.search(run.strip()) else ''
            texts.append(f'<text{quiet} x="{start * CELL_W:.1f}" y="{r * CELL_H + CELL_H * 0.68:.1f}" textLength="{len(run) * CELL_W:.1f}" '
                         f'lengthAdjust="spacingAndGlyphs">{body}</text>')

    lines = ''.join(f'<path class="dg-l{" " + key if key else ""}" d="{"".join(d)}"/>' for key, d in sorted(paths.items()))
    w, hgt = width * CELL_W + 2 * MARGIN, height * CELL_H
    label = ' '.join(' '.join(r.split()) for r in rows if r.strip())
    label = re.sub(r'[─│┌┐└┘├┤┬┴┼▶►◀◄▼▲●]+', ' ', label)
    label = ' '.join(label.split())
    return (f'<figure class="diagram"><svg viewBox="{-MARGIN} 0 {w:.1f} {hgt}" role="img" aria-label="{esc(label[:300])}" '
            f'style="max-width:{w:.0f}px;min-width:{min(w, 560):.0f}px">'
            f'{"".join(boxes)}{lines}{"".join(shapes)}{"".join(pills)}{"".join(texts)}</svg></figure>\n')


# ----------------------------------------------------------------------------------------------------------------------
# One doc

class Site:
    def __init__(self, root, base_url, lenient=False):
        self.root = root
        self.lenient = lenient
        self.warnings = []
        self.docs = os.path.join(root, 'docs')
        self.out = os.path.join(root, 'site', 'docs')
        self.base_url = base_url.rstrip('/')
        self.groups = sitenav.load(os.path.join(root, NAV))
        self.pages = sitenav.pages(self.groups)
        self.by_file = sitenav.page_by_file(self.groups)
        self.images = set()
        self.heading_ids = {}

        missing = [p['file'] for p in self.pages if not os.path.isfile(os.path.join(self.docs, p['file']))]
        for name in missing:
            self.problem(f'{NAV} lists {name}, which is not in docs/', 'the page is left out')
        if missing:
            for group in self.groups:
                group['items'] = [item for item in group['items'] if item.get('file') not in missing]
            self.groups = [group for group in self.groups if group['items']]
            self.pages = sitenav.pages(self.groups)
            self.by_file = sitenav.page_by_file(self.groups)
            if not self.pages:
                raise BuildError(f'{NAV}: none of its docs is in docs/')
        for name in sorted(os.listdir(self.docs)):
            if name.endswith('.md') and name != 'README.md' and name not in self.by_file:
                self.problem(f'docs/{name} is not in {NAV}: add it there, so the site shows it', 'the doc is left out')
        self.drawn = self.load_drawn()

    def problem(self, message, fallback):
        """
        Something the build can't turn into a working page. It fails the build, or with --lenient is a warning, and the
        caller goes on with the fallback it names.
        """
        if not self.lenient:
            raise BuildError(message)
        self.warnings.append(f'{message} ({fallback})')

    def link(self, href, where):
        """
        Where a link of a doc leads on the site. A doc of docs-nav.yml becomes its page, any other file of the repository
        its page on GitHub. A link to a file or a heading that doesn't exist fails the build.
        """
        if re.match(r'^[a-zA-Z][a-zA-Z0-9+.-]*:', href) or href.startswith('//') or href.startswith('#'):
            return href
        path, _, fragment = href.partition('#')
        target = os.path.normpath(os.path.join('docs', unquote(path)))
        full = os.path.join(self.root, target)
        anchor = f'#{fragment}' if fragment else ''
        if target.startswith('..') or not os.path.exists(full):
            self.problem(f'{where}: the link to "{href}" leads to {target}, which does not exist', 'linked on GitHub')
            return f'{REPO}/blob/main/{quote(target)}{anchor}'
        directory, name = os.path.split(target)
        if directory == 'docs' and name in self.by_file:
            return f'{self.by_file[name]["slug"]}.html{anchor}'
        if directory == 'docs' and name.endswith('.md') and name != 'README.md':
            self.problem(f'{where}: the link to "{href}" leads to a doc that is not in {NAV}', 'linked on GitHub')
        elif fragment and target.endswith('.md') and fragment not in self.markdown_ids(full):
            self.problem(f'{where}: {target} has no heading "#{fragment}"', 'linked as it is')
        kind = 'tree' if os.path.isdir(full) else 'blob'
        return f'{REPO}/{kind}/main/{quote(target)}{anchor}'

    def markdown_ids(self, path):
        if path not in self.heading_ids:
            self.heading_ids[path] = markdown_heading_ids(path)
        return self.heading_ids[path]

    def load_drawn(self):
        """
        diagrams.yml: for each doc, the hash of a block and the picture drawn from it.
        """
        with open(DRAWN_LIST, encoding='utf-8') as f:
            entries = yaml.safe_load(f) or []
        drawn = {}
        for entry in entries:
            doc, block, svg = entry.get('doc'), str(entry.get('block', '')), entry.get('svg')
            where = os.path.relpath(DRAWN_LIST, self.root)
            if doc not in self.by_file:
                self.problem(f'{where}: "{doc}" is not a doc in {NAV}', 'the entry is skipped')
            elif not os.path.isfile(os.path.join(DRAWN_DIR, svg or '')):
                self.problem(f'{where}: {svg} is not in {os.path.relpath(DRAWN_DIR, self.root)}/',
                             'the block is drawn from its text')
            else:
                drawn.setdefault(doc, {})[block] = svg
        return drawn

    def drawing(self, name):
        """
        The SVG of a diagram drawn by hand, to be put into the page as it is.
        """
        with open(os.path.join(DRAWN_DIR, name), encoding='utf-8') as f:
            svg = f.read().strip()
        m = re.search(r'viewBox="[-\d.]+ [-\d.]+ ([\d.]+)', svg)
        if not svg.startswith('<svg') or not m:
            self.problem(f'{os.path.relpath(DRAWN_DIR, self.root)}/{name}: an <svg> element with a viewBox',
                         'the block is drawn from its text')
            return None
        width = float(m.group(1))
        # Sized like the generated ones: no wider than drawn, scrolling rather than shrinking past a readable size
        return svg.replace('<svg ', f'<svg style="max-width:{width:.0f}px;min-width:{min(width, 600):.0f}px" ', 1)

    def image(self, src, where):
        if re.match(r'^[a-zA-Z][a-zA-Z0-9+.-]*:', src):
            return src
        target = os.path.normpath(os.path.join('docs', unquote(src)))
        if not target.startswith('docs' + os.sep) or not os.path.isfile(os.path.join(self.root, target)):
            self.problem(f'{where}: the image "{src}" is not a file in docs/', 'left as it is')
            return src
        self.images.add(target)
        return quote(os.path.relpath(target, 'docs'))


def build_markdown():
    md = MarkdownIt('commonmark', {'html': False}).enable('table').enable('strikethrough')

    def fence(self, tokens, idx, options, env):
        token = tokens[idx]
        if token.meta.get('skip'):
            return ''
        if token.meta.get('tabs'):
            return tabbed_code_block(token.meta['tabs'])
        if token.meta.get('drawn'):
            return f'<figure class="diagram drawn">{token.meta["drawn"]}</figure>\n'
        if token.meta.get('diagram'):
            return diagram(token.content)
        return code_block(token.content, token.info)

    def code_inline(self, tokens, idx, options, env):
        content = tokens[idx].content
        if content in STATES:
            return f'<span class="st {STATES[content]}">{content}</span>'
        # A long name, kolbasa_queue_message_age_seconds, may break after a dot or an underscore, so a table column of
        # them doesn't squeeze the others; a short one stays whole. <wbr> copies as nothing
        text = esc(content)
        if len(content) > 20:
            text = re.sub(r'([._])(?=.)', r'\1<wbr>', text)
        return f'<code>{text}</code>'

    def heading_open(self, tokens, idx, options, env):
        token = tokens[idx]
        return f'<{token.tag} id="{esc(token.attrGet("id"))}">'

    def heading_close(self, tokens, idx, options, env):
        token = tokens[idx]
        anchor = ''
        if token.tag == 'h2':
            hid = esc(tokens[idx - 2].attrGet('id'))
            anchor = f'<a class="anchor" href="#{hid}" aria-label="Link to this section">#</a>'
        return f'{anchor}</{token.tag}>\n'

    def table_open(self, tokens, idx, options, env):
        return '<div class="tbl"><table>\n'

    def table_close(self, tokens, idx, options, env):
        return '</table></div>\n'

    def blockquote_open(self, tokens, idx, options, env):
        return '<blockquote class="callout">\n'

    md.add_render_rule('fence', fence)
    md.add_render_rule('code_block', lambda self, tokens, idx, options, env: code_block(tokens[idx].content, ''))
    md.add_render_rule('code_inline', code_inline)
    md.add_render_rule('heading_open', heading_open)
    md.add_render_rule('heading_close', heading_close)
    md.add_render_rule('table_open', table_open)
    md.add_render_rule('table_close', table_close)
    md.add_render_rule('blockquote_open', blockquote_open)
    return md


STATE_CELL = re.compile(r'^(' + '|'.join(STATES) + r')(\s*\+\s*(' + '|'.join(STATES) + r'))*$')


def label_state_cells(tokens):
    """
    Shows a table cell of nothing but state names, `READY` or `SCHEDULED + READY`, as state labels, as if each name
    were written as inline code.
    """
    for i, token in enumerate(tokens):
        if token.type != 'inline' or i == 0 or tokens[i - 1].type != 'td_open':
            continue
        if len(token.children) != 1 or token.children[0].type != 'text' or not STATE_CELL.match(token.children[0].content.strip()):
            continue
        names = re.findall(r'[A-Z_]+', token.children[0].content)
        html = ' + '.join(f'<span class="st {STATES[n]}">{n}</span>' for n in names)
        token.children[0].type = 'html_inline'
        token.children[0].content = html


def section_end(tokens, start):
    """
    Where the section of the h2 at start ends: at the next h1 or h2.
    """
    i = start + 3
    while i < len(tokens) and not (tokens[i].type == 'heading_open' and tokens[i].tag in ('h1', 'h2')):
        i += 1
    return i


def render_doc(site, md, page):
    where = f'docs/{page["file"]}'
    with open(os.path.join(site.docs, page['file']), encoding='utf-8') as f:
        tokens = md.parse(f.read())
    label_state_cells(tokens)

    # Heading ids first, over all headings in their order, as GitHub counts them
    slugger = Slugger()
    for i, t in enumerate(tokens):
        if t.type == 'heading_open':
            t.attrSet('id', slugger.slug(inline_text(tokens[i + 1])))

    # The first h1 is the title, and a paragraph right after it the lede
    h1 = next((i for i, t in enumerate(tokens) if t.type == 'heading_open' and t.tag == 'h1'), None)
    lede_tokens = []
    if h1 is None:
        site.problem(f'{where}: no "# Title" heading', f'titled "{page["title"]}"')
        title = page['title']
    else:
        title = inline_text(tokens[h1 + 1])
        del tokens[h1:h1 + 3]
    if h1 is not None and h1 < len(tokens) and tokens[h1].type == 'paragraph_open':
        lede_tokens = tokens[h1:h1 + 3]
        del tokens[h1:h1 + 3]

    # The doc's own table of contents: the page has one on the right
    i = 0
    while i < len(tokens):
        t = tokens[i]
        if t.type == 'heading_open' and t.tag == 'h2' and inline_text(tokens[i + 1]).strip().lower() == 'table of contents':
            del tokens[i:section_end(tokens, i)]
        else:
            i += 1

    # Links and images, in the lede and the body alike
    for t in lede_tokens + tokens:
        children = t.children or []
        for n, child in enumerate(children):
            if child.type == 'link_open':
                href = child.attrGet('href')
                new = site.link(href, where)
                child.attrSet('href', new)
                # "[Message IDs.md](Message%20IDs.md)" reads "Message IDs" on the site
                if not re.match(r'^[a-z]+:', new):
                    k = n + 1
                    while k < len(children) and children[k].type != 'link_close':
                        k += 1
                    last = children[k - 1] if k - 1 > n else None
                    if last is not None and last.type == 'text' and last.content.endswith('.md'):
                        last.content = last.content[:-3]
            elif child.type == 'image':
                child.attrSet('src', site.image(child.attrGet('src'), where))

    # Code: neighboring Kotlin and Java blocks share a box, box-drawing blocks are diagrams, drawn by hand or here
    drawn = site.drawn.get(page['file'], {})
    blocks, used = [], set()
    for i, t in enumerate(tokens):
        if t.type != 'fence' or t.meta.get('skip'):
            continue
        lang = t.info.split()[0].lower() if t.info.strip() else ''
        if lang in UNSUPPORTED_DIAGRAMS:
            site.problem(f'{where}: a "{lang}" diagram; docs-to-site.py can only draw diagrams made of box-drawing '
                         f'characters, in a code block without a language', 'shown as code')
            continue
        if not lang and block_hash(t.content) in drawn:
            used.add(block_hash(t.content))
            svg = site.drawing(drawn[block_hash(t.content)])
            if svg:
                t.meta['drawn'] = svg
                continue
        if not lang and is_diagram(t.content):
            blocks.append(f'line {t.map[0] + 1}: {block_hash(t.content)}')
            t.meta['diagram'] = True
            continue
        nxt = tokens[i + 1] if i + 1 < len(tokens) else None
        if nxt is not None and nxt.type == 'fence' and nxt.level == t.level:
            pair = {lang, nxt.info.split()[0].lower() if nxt.info.strip() else ''}
            if pair == {'kotlin', 'java'}:
                blocks = [(t.content.rstrip('\n'), lang), (nxt.content.rstrip('\n'), 'kotlin' if lang == 'java' else 'java')]
                blocks.sort(key=lambda b: b[1] != 'kotlin')
                t.meta['tabs'] = blocks
                nxt.meta['skip'] = True

    for block, name in drawn.items():
        if block in used:
            continue
        site.problem(f'{where} has no block {block}, the one diagrams/{name} is drawn from: it changed or went away. '
                     f'Redraw the picture to match the block (draw-diagrams.py), then put the block\'s new hash into '
                     f'diagrams/diagrams.yml. The diagram blocks of this doc now: {", ".join(blocks) or "none"}',
                     'the block is drawn from its text')

    body = md.renderer.render(tokens, md.options, {})
    lede = md.renderer.render(lede_tokens, md.options, {}) if lede_tokens else ''
    lede_text = inline_text(lede_tokens[1]) if lede_tokens else ''
    if not lede_text:
        first = next((i for i, t in enumerate(tokens) if t.type == 'paragraph_open'), None)
        lede_text = inline_text(tokens[first + 1]) if first is not None else title
    toc = [(t.attrGet('id'), inline_text(tokens[i + 1])) for i, t in enumerate(tokens)
           if t.type == 'heading_open' and t.tag == 'h2']
    return title, lede, lede_text, body, toc


# ----------------------------------------------------------------------------------------------------------------------
# The page around a doc

def description(text, limit=200):
    text = ' '.join(text.split())
    if len(text) <= limit:
        return text
    cut = text[:limit]
    end = cut.rfind('. ')
    return cut[:end + 1] if end > 60 else cut[:cut.rfind(' ')] + '…'


def page_html(site, page, title, lede, lede_text, body, toc):
    slug = page['slug']
    index = site.pages.index(page)
    prev = site.pages[index - 1] if index > 0 else None
    nxt = site.pages[index + 1] if index + 1 < len(site.pages) else None
    first = site.pages[0]

    def side_items():
        out = []
        for group in site.groups:
            items = []
            for item in group['items']:
                if 'href' in item:
                    items.append(f'<li><a href="../{esc(item["href"])}">{esc(item["title"])}</a></li>')
                else:
                    current = ' aria-current="page"' if item['slug'] == slug else ''
                    items.append(f'<li><a href="{esc(item["slug"])}.html"{current}>{esc(item["title"])}</a></li>')
            out.append((group['name'], ''.join(items)))
        return out

    groups = side_items()
    side = ''.join(f'<span class="k">{esc(name)}</span><ul>{items}</ul>' for name, items in groups)
    side_mobile = ''.join(items for _, items in groups)
    toc_html = ''.join(f'<li><a href="#{esc(hid)}">{esc(text)}</a></li>' for hid, text in toc)
    pager = ''
    if prev or nxt:
        pager = '<div class="pager" role="navigation" aria-label="Previous and next">'
        pager += f'<a href="{esc(prev["slug"])}.html"><span>Previous</span><b>{esc(prev["title"])}</b></a>' if prev else '<span></span>'
        pager += f'<a class="next" href="{esc(nxt["slug"])}.html"><span>Next</span><b>{esc(nxt["title"])}</b></a>' if nxt else ''
        pager += '</div>'
    url = f'{site.base_url}/docs/{slug}.html'
    desc = description(lede_text)
    edit = f'{REPO}/blob/main/docs/{quote(page["file"])}'
    full_title = f'{title} · kolbasa docs'

    return fill(TEMPLATE, {
        'title': esc(full_title), 'description': esc(desc), 'url': esc(url), 'image': esc(f'{site.base_url}/og.png'),
        'first': esc(first['slug']), 'group': esc(page['group']), 'h1': esc(title),
        'lede': lede.replace('<p>', '<p class="lede">', 1), 'body': body, 'pager': pager,
        'side': side, 'side_mobile': side_mobile, 'edit': esc(edit),
        'toc': '' if not toc else f'<span class="k">On this page</span><ul id="toc">{toc_html}</ul>',
    })


def fill(template, values):
    """
    Puts the values into the {{name}} places of the template. The template is HTML with CSS and a script, full of
    braces, so str.format won't do.
    """
    def value(m):
        if m.group(1) not in values:
            raise BuildError(f'docs-page.html: no value for {{{{{m.group(1)}}}}}')
        return values[m.group(1)]
    return re.sub(r'\{\{(\w+)\}\}', value, template)


REDIRECT = '''<!DOCTYPE html>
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
'''


# ----------------------------------------------------------------------------------------------------------------------
# Every link of the site

ID_RX = re.compile(r'\sid="([^"]+)"')
LINK_RX = re.compile(r'\s(?:href|src)="([^"]*)"')


def check_links(site_dir):
    """
    Checks every relative link and anchor of every page in site_dir. Links built by a script ("${...}") are skipped.
    """
    files = {}
    for dirpath, _, names in os.walk(site_dir):
        for name in names:
            if name.endswith('.html'):
                path = os.path.join(dirpath, name)
                with open(path, encoding='utf-8') as f:
                    files[os.path.normpath(path)] = f.read()
    ids = {path: set(ID_RX.findall(text)) for path, text in files.items()}

    errors = []
    for path, text in sorted(files.items()):
        rel = os.path.relpath(path, site_dir)
        for href in LINK_RX.findall(text):
            if not href or '$' in href or re.match(r'^[a-zA-Z][a-zA-Z0-9+.-]*:', href) or href.startswith('//'):
                continue
            parts = urlsplit(href)
            if parts.path:
                target = os.path.normpath(os.path.join(os.path.dirname(path), unquote(parts.path)))
                if os.path.isdir(target):
                    target = os.path.join(target, 'index.html')
                if not os.path.exists(target):
                    errors.append(f'{rel}: "{href}" leads to a file that does not exist')
                    continue
            else:
                target = path
            if parts.fragment and target in ids and parts.fragment not in ids[target]:
                errors.append(f'{rel}: "{href}" leads to an anchor that does not exist')
    return errors


# ----------------------------------------------------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description='Build the documentation pages of the site from docs/*.md.')
    parser.add_argument('--base-url', default=DEFAULT_BASE_URL, help='the address of the site, for og:url and og:image')
    parser.add_argument('--repo-root', default='.', help='the root of the repository')
    parser.add_argument('--lenient', action='store_true',
                        help='build what can be built: report a broken link or doc as a warning, not a failure')
    args = parser.parse_args()

    try:
        site = Site(os.path.abspath(args.repo_root), args.base_url, args.lenient)
        md = build_markdown()
        if os.path.isdir(site.out):
            shutil.rmtree(site.out)
        os.makedirs(site.out)

        for page in site.pages:
            title, lede, lede_text, body, toc = render_doc(site, md, page)
            with open(os.path.join(site.out, f'{page["slug"]}.html'), 'w', encoding='utf-8') as f:
                f.write(page_html(site, page, title, lede, lede_text, body, toc))
        with open(os.path.join(site.out, 'index.html'), 'w', encoding='utf-8') as f:
            f.write(fill(REDIRECT, {'first': esc(site.pages[0]['slug'])}))
        for image in sorted(site.images):
            target = os.path.join(site.out, os.path.relpath(image, 'docs'))
            os.makedirs(os.path.dirname(target), exist_ok=True)
            shutil.copyfile(os.path.join(site.root, image), target)

        errors = check_links(os.path.join(site.root, 'site'))
        if errors and not site.lenient:
            raise BuildError('broken links:\n  ' + '\n  '.join(errors))
        site.warnings += [f'broken link: {e}' for e in errors]
    except (BuildError, sitenav.NavError) as e:
        sys.exit(f'docs-to-site: {e}')

    # In a workflow run, a ::warning:: line becomes an annotation on the run's summary page
    prefix = '::warning::' if os.environ.get('GITHUB_ACTIONS') else 'warning: '
    for warning in site.warnings:
        print(f'{prefix}docs-to-site: {warning}')
    problems = f', {len(site.warnings)} problems left as warnings' if site.warnings else ''
    print(f'docs-to-site: {len(site.pages)} pages in site/docs, links checked{problems}')


TEMPLATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'docs-page.html')
with open(TEMPLATE_FILE, encoding='utf-8') as _f:
    TEMPLATE = _f.read()

if __name__ == '__main__':
    main()
