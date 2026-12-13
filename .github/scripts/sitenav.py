"""
The documentation section of the site, as site/docs-nav.yml describes it.

Shared by docs-to-site.py, which builds the pages, and changelog-to-site.py, which links to them.
"""

import os

import yaml

REPO = 'https://github.com/vgv/kolbasa'


class NavError(Exception):
    pass


def default_slug(file):
    """
    The address of a page when docs-nav.yml names none: "Message IDs.md" becomes "message-ids".
    """
    return os.path.splitext(file)[0].strip().lower().replace(' ', '-')


def load(nav_file):
    """
    Reads docs-nav.yml. Returns the groups, each a dict with `name` and `items`; an item is a dict with `title` and either
    `file` and `slug` (a doc page) or `href` (another page of the site).
    """
    with open(nav_file, encoding='utf-8') as f:
        data = yaml.safe_load(f)

    groups = []
    slugs = {}
    for group in data.get('groups') or []:
        name = group.get('name')
        if not name:
            raise NavError(f'{nav_file}: a group without a name')
        items = []
        for entry in group.get('pages') or []:
            if 'file' in entry:
                file = entry['file']
                slug = entry.get('slug') or default_slug(file)
                if slug in slugs:
                    raise NavError(f'{nav_file}: {file} and {slugs[slug]} have the same slug "{slug}"')
                slugs[slug] = file
                items.append({'file': file, 'slug': slug, 'title': entry.get('title') or os.path.splitext(file)[0]})
            elif 'href' in entry:
                if not entry.get('title'):
                    raise NavError(f'{nav_file}: the link to {entry["href"]} has no title')
                items.append({'href': entry['href'], 'title': entry['title']})
            else:
                raise NavError(f'{nav_file}: an entry in "{name}" has neither file nor href')
        groups.append({'name': name, 'items': items})

    if not pages(groups):
        raise NavError(f'{nav_file}: no pages')
    return groups


def pages(groups):
    """
    The doc pages in their order, each with the name of its group.
    """
    return [dict(item, group=group['name']) for group in groups for item in group['items'] if 'file' in item]


def page_by_file(groups):
    """
    The doc pages by the name of their .md file.
    """
    return {page['file']: page for page in pages(groups)}
