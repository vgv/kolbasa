# The kolbasa site

The site is published to GitHub Pages by [pages.yml](../.github/workflows/pages.yml). Its pages:

- `index.html`, `butcher.html` and `changelog.html`, written by hand. Each one is self-contained.
- `docs/`, the documentation section. It is built from [docs/*.md](../docs) and never written by hand: Git ignores it,
  and the workflow builds it again on every deploy.

This file and [docs-nav.yml](docs-nav.yml) are for the build only: the workflow leaves them out of the published site.

## What the build changes

Before the upload, the workflow:

1. puts the latest release version into the install snippet of `index.html`, the `const V = '…';` line;
2. rewrites the releases of `changelog.html`, between `REL:BEGIN` and `REL:END`, from `CHANGELOG.md`
   (`.github/scripts/changelog-to-site.ts`);
3. builds `docs/` from `docs/*.md` and checks every link of the site (`.github/scripts/docs-to-site.ts`);
4. makes the addresses of the pages of `site/` absolute, their canonical link, `og:url`, `og:image` and the `url` of
   the JSON-LD, and writes `sitemap.xml` (`.github/scripts/site-urls.ts`).

So don't edit the version or the releases array by hand: the next deploy overwrites them.

A page of `site/` keeps its own address relative, `<link rel="canonical" href="butcher.html">`, and needs a canonical
link, an `og:url` the same and an `og:image`: the deploy fails without them.

### The address of the site

The canonical links, link previews and sitemap need the site's address. The workflow takes it from the repository
variable `SITE_URL` (Settings → Secrets and variables → Actions → Variables) when it is set, for example
`https://kolbasa.dev`; otherwise from the Pages settings, which give the custom domain once Pages has one; otherwise it
is `https://vgv.github.io/kolbasa`. Nothing in the pages needs changing for a new address, but the link at the top of
`README.md`.

## The documentation section

Every doc listed in [docs-nav.yml](docs-nav.yml) becomes a page, `docs/<slug>.html`, in the site's design. The docs
themselves carry nothing for the site: they are plain GitHub Markdown, and GitHub shows them as they are.

The first page is the repository's README, as "Getting started": what kolbasa is, how to add it, and a walk through
the examples. docs-nav.yml gives it its heading and leaves out its list of the docs, which the sidebar already is;
the badges above its `# kolbasa` are left out too. Its links are read from the root of the repository, as GitHub reads
them, and a link to the README from a doc leads to this page.

### Adding a doc

1. Write the `.md` file in `docs/`. Its first `# Heading` is the page title, and the paragraph right under it is the
   lede: the site shows it larger, and uses it as the page's description in search results and link previews.
2. Add a line for it to [docs-nav.yml](docs-nav.yml), in the group and at the place where it belongs:
   ```yaml
   - file: Queue tuning.md
   ```
   The sidebar shows it as "Queue tuning", at `docs/queue-tuning.html`. Set `title` or `slug` in the same entry to
   change either.

That is all: the sidebar, the Previous / Next links and the page itself come from these two. A `.md` file in `docs/`
that `docs-nav.yml` doesn't list fails the build, so a doc can't go missing from the site unnoticed.

### Writing for both GitHub and the site

Link the way GitHub expects:

- To another doc: `[Sweep](Architecture.md#sweep)`. On the site it leads to the page and the same heading: a heading's
  anchor is the one GitHub gives it.
- To anything else in the repository: a relative path, `[the example](../examples/src/main/kotlin/kolbasa/example/SimpleExample.kt)`.
  On the site it leads to the file on GitHub.

A link to a file or a heading that doesn't exist fails the build of a pull request, and so does a doc missing from
`docs-nav.yml`. A deploy from `main` doesn't fail on them: it builds with `--lenient`, which turns each problem into a
warning on the workflow run and gives the page the closest thing that works (a link to the file on GitHub, a diagram
drawn from its block, a code block), so a broken doc never keeps the rest of the site from updating.

What the site does with the rest:

- A `## Table of Contents` section is left out: every page has its contents on the right.
- A code block shows its language and a Copy button, and its code is colored with [Shiki](https://shiki.style), the
  grammars of VS Code, in the site's palette. A ` ```kotlin ` block followed right away by a ` ```java ` one
  becomes one block with a Kotlin and a Java tab.
- A code block without a language that draws with box-drawing characters (`─ │ ┌ ┐ └ ┘ ├ ┤ ┬ ┴ ┼`, arrows `▶ ▼ ▲ ◀`,
  or `>` and `<` at the end of a line) becomes an SVG diagram in the site's colors. In it a state name gets a label,
  an arrow into `RETRY` or `DEAD` turns red and one into `COMPLETED` green, and a box gets a fill. Mermaid and other
  diagram languages aren't supported: they fail the build.
- A table stays a table on any screen and scrolls within itself when it is too wide. One with 4 or more columns, or
  with a cell longer than 60 characters, becomes cards on a phone: a row a card, every value under its column's name.
  A cell of nothing but inline code shows it as plain monospace text.
- `SCHEDULED`, `READY`, `IN_FLIGHT`, `RETRY`, `DEAD` and `COMPLETED` written as inline code, or alone in a table cell,
  become colored state labels.

### Diagrams drawn by hand

A few of the most important diagrams are drawn for the site by hand, in `.github/scripts/diagrams/`, by
`.github/scripts/draw-diagrams.ts`. The doc keeps its box-drawing block, which GitHub shows, and
[diagrams.yml](../.github/scripts/diagrams/diagrams.yml) says which block each picture replaces on the site. A block is
named there by a hash of its text, so a change to the block fails the build until its picture is redrawn and the hash
updated; the error message lists the doc's blocks with their new hashes.

## Building the site locally

The build scripts are TypeScript, run by [Bun](https://bun.sh); `.github/scripts/package.json` names the version the
workflow uses. Once, install their packages:

```sh
cd .github/scripts
bun install
```

Then, from the same directory:

```sh
bun run build                     # the changelog page, then the docs pages and the check of every link
bun run docs -- --lenient         # the docs pages only, the way a deploy builds them: problems are warnings
bun run typecheck                 # after a change to a script
bun run serve                     # serves site/; open http://localhost:8000/
```

With [mise](https://mise.jdx.dev), `mise exec bun@1.4.5 -- bun run build` runs the same without installing Bun.

To change how a docs page looks, edit `.github/scripts/docs-page.html`; the pages of `site/` itself need no build.
After a change to a hand-drawn diagram, `bun run diagrams` draws them again.
