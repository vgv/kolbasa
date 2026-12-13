#!/usr/bin/env python3
"""
Puts the releases from CHANGELOG.md into site/changelog.html.

The page keeps its releases in a JavaScript array between the `REL:BEGIN` and `REL:END` markers; this script rewrites
that array from CHANGELOG.md, so the page never needs editing by hand. The Pages workflow runs it before every deploy.

Usage: changelog-to-site.py [CHANGELOG.md] [site/changelog.html]

Needs the packages of requirements.txt, next to this script: it reads site/docs-nav.yml.
"""

import json
import os
import re
import sys

import sitenav

REPO = sitenav.REPO

KINDS = {
    'Breaking changes': 'b',
    'Schema': 's',
    'Added': 'a',
    'Changed': 'c',
    'Fixed': 'f',
}

RELEASE = re.compile(r'^## \[(\d+\.\d+\.\d+)\]\(([^)]*)\) - \d{4}-\d{2}-\d{2}$')
COMPARE = re.compile(r'/compare/v(\d+\.\d+\.\d+)\.\.\.v')
SECTION = re.compile(r'^### (.+)$')
# The pull request link that ends a summary: the page links to the diff instead, so it is cut off
PR = re.compile(r'\s*\(\[#(\d+)\]\([^)]*\)\)')
LINK = re.compile(r'\[([^\]]+)\]\((?:<([^>]+)>|([^)\s]+))\)')

BEGIN = '/* REL:BEGIN */'
END = '/* REL:END */'


def fail(message):
    sys.exit(f'changelog-to-site: {message}')


def links(text, docs):
    """
    Points every link where the changelog page can follow it: a doc of the site's documentation becomes its page,
    docs/<slug>.html, any other path in the repository its page on GitHub.
    """

    def absolute(m):
        target = m.group(2) or m.group(3)
        if not re.match(r'https?://', target):
            path, _, anchor = target.partition('#')
            directory, name = os.path.split(path.replace('%20', ' '))
            if directory == 'docs' and name in docs:
                target = f'docs/{docs[name]["slug"]}.html' + (f'#{anchor}' if anchor else '')
            else:
                target = f'{REPO}/blob/main/{target}'
        return f'[{m.group(1)}]({target.replace(" ", "%20")})'

    # Code blocks are left as they are
    parts = re.split(r'(```[\s\S]*?\n```)', text)
    return ''.join(part if part.startswith('```') else LINK.sub(absolute, part) for part in parts)


def bullets(lines):
    """
    Joins a Markdown list, whose items may wrap onto indented lines, into one string per item. A fenced code block inside
    an item keeps its lines: it stays in the string as a fence, with newlines around it, for the page to render.
    """
    items = []
    fence = None
    for line in lines:
        if fence is not None:
            if not line.startswith('  ') and line.strip():
                fail(f'unclosed code block in a list: {line!r}')
            code = line[2:]
            items[-1] += '\n' + code
            if code.strip() == fence:
                fence = None
        elif line.startswith('- '):
            items.append(line[2:].strip())
        elif line.startswith('  ') and items:
            text = line.strip()
            if text.startswith('```'):
                fence = '```'
                items[-1] += '\n' + text
            elif items[-1].endswith('```'):
                items[-1] += '\n' + text
            else:
                items[-1] += ' ' + text
        elif line.strip():
            fail(f'unexpected line in a list: {line!r}')
    if fence is not None:
        fail('unclosed code block at the end of a list')
    return items


def parse(text, docs):
    releases = []
    for block in re.split(r'^(?=## )', text, flags=re.M)[1:]:
        lines = block.rstrip('\n').split('\n')
        m = RELEASE.match(lines[0])
        if not m:
            fail(f'unexpected release heading: {lines[0]!r}')
        version, link = m.groups()
        previous = COMPARE.search(link)

        # Everything before the first `###` is the summary: one paragraph, or `Highlights (#PR):` and a list
        body = lines[1:]
        first = next((i for i, line in enumerate(body) if SECTION.match(line)), len(body))
        intro = [line for line in body[:first] if line.strip()]
        intro_text = ' '.join(line.strip() for line in intro)
        if intro and intro[0].startswith('Highlights'):
            highlights = bullets(intro[1:])
            if not highlights:
                fail(f'{version}: Highlights without a list')
            headline = '. '.join(h.rstrip('.') for h in highlights) + '.'
        else:
            headline = PR.sub('', intro_text).strip()

        items = []
        kind = None
        section = []
        for line in body[first:] + ['### END']:
            s = SECTION.match(line)
            if s:
                if kind:
                    items += [[kind, links(item, docs)] for item in bullets(section)]
                if s.group(1) == 'END':
                    break
                if s.group(1) not in KINDS:
                    fail(f'{version}: unknown section {s.group(1)!r}')
                kind = KINDS[s.group(1)]
                section = []
            else:
                section.append(line)

        releases.append({
            'v': version, 'h': links(headline, docs), 'i': items,
            'previous': previous.group(1) if previous else None
        })

    if not releases:
        fail('no releases found')
    return releases


def js(value):
    """
    A JavaScript literal that is safe inside a <script> element.
    """
    return json.dumps(value, ensure_ascii=False).replace('</', '<\\/')


def render(releases):
    out = ['const REL = [']
    for n, r in enumerate(releases):
        head = ', '.join(f'{k}:{js(r[k])}' for k in ('v', 'h'))
        tail = ',' if n < len(releases) - 1 else ''
        if not r['i']:
            out.append(f' {{{head}, i:[]}}{tail}')
            continue
        out.append(f' {{{head}, i:[')
        out += [f'  {js(item)}' + (',' if k < len(r['i']) - 1 else '') for k, item in enumerate(r['i'])]
        out.append(f' ]}}{tail}')
    out.append('];')
    # The version before the oldest entry: the upgrade picker offers it as "… or older"
    older = releases[-1]['previous']
    if not older:
        fail(f'{releases[-1]["v"]}: no compare link to the previous version')
    out.append(f'const OLDER = {js(older)};')
    return '\n'.join(out)


def main():
    changelog = sys.argv[1] if len(sys.argv) > 1 else 'CHANGELOG.md'
    page = sys.argv[2] if len(sys.argv) > 2 else 'site/changelog.html'

    # The docs of the site's documentation, so a link to one leads to its page; docs-nav.yml is in site/, next to the page
    try:
        docs = sitenav.page_by_file(sitenav.load(os.path.join(os.path.dirname(page), 'docs-nav.yml')))
    except sitenav.NavError as e:
        fail(str(e))
    with open(changelog, encoding='utf-8') as f:
        releases = parse(f.read(), docs)
    with open(page, encoding='utf-8') as f:
        html = f.read()

    start, end = html.find(BEGIN), html.find(END)
    if start < 0 or end < start:
        fail(f'{page}: no {BEGIN} ... {END} markers')
    html = html[:start + len(BEGIN)] + '\n' + render(releases) + '\n' + html[end:]

    with open(page, 'w', encoding='utf-8') as f:
        f.write(html)
    print(f'changelog-to-site: {len(releases)} releases, latest {releases[0]["v"]}')


if __name__ == '__main__':
    main()
