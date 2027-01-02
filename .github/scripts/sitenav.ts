/**
 * The documentation section of the site, as site/docs-nav.yml describes it.
 *
 * Shared by docs-to-site.ts, which builds the pages, and changelog-to-site.ts, which links to them.
 */

import { readFileSync } from 'node:fs';
import { posix } from 'node:path';
import { parse } from 'yaml';

export const REPO = 'https://github.com/vgv/kolbasa';

export class NavError extends Error {}

/**
 * A doc page: a .md file of docs/ and the address it gets on the site.
 */
export interface DocItem {
  // Relative to docs/: "Architecture.md", or "../README.md" for a file elsewhere in the repository
  file: string;
  slug: string;
  title: string;
  // The heading of the page, in place of the doc's own "# Title"
  heading?: string;
  // The h2 sections of the doc the page leaves out, by their heading
  skip: string[];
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
 * A file name without its directory and extension: "Message IDs.md" becomes "Message IDs".
 */
function stem(file: string): string {
  return posix.basename(file).replace(/\.[^.]*$/, '');
}

/**
 * Where the .md file of a doc is in the repository: "docs/Architecture.md", "README.md".
 */
export function repoPath(file: string): string {
  return posix.normalize(posix.join('docs', file));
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
    const group = (raw ?? {}) as { name?: string; pages?: Record<string, string | string[]>[] };
    const name = group.name;
    if (!name) throw new NavError(`${navFile}: a group without a name`);
    const items: NavItem[] = [];
    for (const entry of group.pages ?? []) {
      const text = (key: string): string | undefined => {
        const value = entry[key];
        if (value === undefined || typeof value === 'string') return value;
        throw new NavError(`${navFile}: "${key}" of an entry in "${name}" is a list, not a text`);
      };
      const file = text('file');
      const href = text('href');
      if (file !== undefined) {
        const slug = text('slug') || defaultSlug(file);
        const other = slugs.get(slug);
        if (other !== undefined) throw new NavError(`${navFile}: ${file} and ${other} have the same slug "${slug}"`);
        slugs.set(slug, file);
        const skip = entry.skip ?? [];
        if (!Array.isArray(skip)) throw new NavError(`${navFile}: "skip" of ${file} is not a list`);
        items.push({ file, slug, title: text('title') || stem(file), heading: text('heading'), skip });
      } else if (href !== undefined) {
        const title = text('title');
        if (!title) throw new NavError(`${navFile}: the link to ${href} has no title`);
        items.push({ href, title });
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
 * The doc pages by where their .md file is in the repository: "docs/Architecture.md", "README.md".
 */
export function pageByPath(groups: NavGroup[]): Map<string, Page> {
  return new Map(pages(groups).map(page => [repoPath(page.file), page]));
}
