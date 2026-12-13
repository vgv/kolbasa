/**
 * The documentation section of the site, as site/docs-nav.yml describes it.
 *
 * Shared by docs-to-site.ts, which builds the pages, and changelog-to-site.ts, which links to them.
 */

import { readFileSync } from 'node:fs';
import { parse } from 'yaml';

export const REPO = 'https://github.com/vgv/kolbasa';

export class NavError extends Error {}

/**
 * A doc page: a .md file of docs/ and the address it gets on the site.
 */
export interface DocItem {
  file: string;
  slug: string;
  title: string;
}

/**
 * A link in the sidebar to another page of the site.
 */
export interface LinkItem {
  href: string;
  title: string;
}

export type NavItem = DocItem | LinkItem;

export interface NavGroup {
  name: string;
  items: NavItem[];
}

export interface Page extends DocItem {
  group: string;
}

export function isDoc(item: NavItem): item is DocItem {
  return 'file' in item;
}

/**
 * A file name without its extension: "Message IDs.md" becomes "Message IDs".
 */
function stem(file: string): string {
  return file.replace(/\.[^.]*$/, '');
}

/**
 * The address of a page when docs-nav.yml names none: "Message IDs.md" becomes "message-ids".
 */
export function defaultSlug(file: string): string {
  return stem(file).trim().toLowerCase().replaceAll(' ', '-');
}

/**
 * Reads docs-nav.yml. Returns the groups, each with a name and its items: a doc page or a link to another page.
 */
export function load(navFile: string): NavGroup[] {
  const data = (parse(readFileSync(navFile, 'utf8')) ?? {}) as { groups?: unknown[] };

  const groups: NavGroup[] = [];
  const slugs = new Map<string, string>();
  for (const raw of data.groups ?? []) {
    const group = (raw ?? {}) as { name?: string; pages?: Record<string, string>[] };
    const name = group.name;
    if (!name) throw new NavError(`${navFile}: a group without a name`);
    const items: NavItem[] = [];
    for (const entry of group.pages ?? []) {
      if (entry.file !== undefined) {
        const file = entry.file;
        const slug = entry.slug || defaultSlug(file);
        const other = slugs.get(slug);
        if (other !== undefined) throw new NavError(`${navFile}: ${file} and ${other} have the same slug "${slug}"`);
        slugs.set(slug, file);
        items.push({ file, slug, title: entry.title || stem(file) });
      } else if (entry.href !== undefined) {
        if (!entry.title) throw new NavError(`${navFile}: the link to ${entry.href} has no title`);
        items.push({ href: entry.href, title: entry.title });
      } else {
        throw new NavError(`${navFile}: an entry in "${name}" has neither file nor href`);
      }
    }
    groups.push({ name, items });
  }

  if (pages(groups).length === 0) throw new NavError(`${navFile}: no pages`);
  return groups;
}

/**
 * The doc pages in their order, each with the name of its group.
 */
export function pages(groups: NavGroup[]): Page[] {
  return groups.flatMap(group => group.items.filter(isDoc).map(item => ({ ...item, group: group.name })));
}

/**
 * The doc pages by the name of their .md file.
 */
export function pageByFile(groups: NavGroup[]): Map<string, Page> {
  return new Map(pages(groups).map(page => [page.file, page]));
}
