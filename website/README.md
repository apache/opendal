# Apache OpenDAL Website

This website is built using [Docusaurus 2](https://docusaurus.io/), a modern static website generator.

## Installation

```
$ pnpm install
```

## Local Development

```
$ pnpm start
```

This command starts a local development server and opens up a browser window. Most changes are reflected live without having to restart the server.

## Build

```
$ pnpm build
```

This command generates static content into the `build` directory and can be served using any static contents hosting service.

## LLM documentation

Run `pnpm build` to publish the static files below. Run `pnpm llms` to
regenerate them from an existing build. Paths are relative to the published
site root, including its version prefix. Every HTML page advertises
`llms.txt` with a `text/plain` alternate link.

- `llms.txt` links to task guides, compact indexes, HTML directories, JSON
  catalogs and the rest of the documentation.
- `llms-full.txt` includes one Markdown page per catalog entry, with all
  available binding examples. Language tabs share the same page.
- `llms-services.txt`, `llms-layers.txt` and `llms-ecosystem.txt` list
  storage backends, operator layers and community projects respectively.

| Markdown page | JSON catalog | Contents |
| --- | --- | --- |
| `services/{scheme}.md` | `llms/services.json` | Built-in configuration and examples, community packages and maintainers |
| `layers/{slug}.md` | `llms/layers.json` | Categories, Cargo features and bindings |
| `ecosystem/{slug}.md` | `llms/ecosystem.json` | Community integrations and tools, versions and upstream links |
| Service pages and the [capability matrix](https://opendal.apache.org/services/capabilities/) | `llms/capabilities.json` | All capability groups, fields, native declarations, conditions and limits |

The build reads the same catalog data as the HTML directories. Each detail
page advertises its Markdown URL with a `text/markdown` alternate link and
offers **Copy Markdown** and **.md** beside the breadcrumb. The JSON catalogs
link to these pages through `url` and `markdownUrl` and omit example bodies.

The six task guides cover Rust, Python, Node.js, Go, Java and operator URIs.
Edit the package's `LLMS.md` for the runnable example and compact reference.
The website adds recipes from each language's `04-tasks.md` and shared connection
advice from `config/operator-uri.md`. The URI guide also includes the operator
configuration specification. Release version updates change the package guide
headings. Run `pnpm test` to check the versions and generated links.

CI also includes Rust API documentation in `llms.txt` and `llms-full.txt`.

To include Rust content locally, download the `rust-llms-documentation` artifact from a successful Docs workflow and set `OPENDAL_RUSTDOC_LLMS` to its `llms.json` file:

```bash
OPENDAL_RUSTDOC_LLMS=/tmp/opendal-rust-llms/llms.json pnpm build
```

## Images and badges

Website images are resolved locally by `plugins/local-images.js`. The resolver runs before Markdown compilation and on the generated API documentation, so client navigation and standalone API pages use the same resources. It does not download images during a build.

- Shared README and rustdoc sources use `https://opendal.apache.org/img/` URLs for project images. The website resolves them to files in `static/img/`, with the current website base URL.
- Badges are generated as self-contained SVG data URLs. Version badges show the version of the documented Rust, Node.js, or Ruby package, read from that package's manifest. CI, package-download, and Discord badges are fixed links rather than live metrics.
- Unknown external images fail the build with their page and URL. Add a local asset or an explicit badge presentation to the resolver instead of adding a network fallback.

Run `pnpm test` to check image paths in API HTML, independent package versions, and errors for unknown external images. To test a nested deployment path, run `OPENDAL_WEBSITE_BASE_URL=/opendal/opendal-docs-stable/ pnpm build`.

## Social previews

The build renders a site card and a card for each blog post from its title,
authors and publication date. Set a short `description` in the post front matter.
To use your own image, set `image` to a relative asset (`./cover.png`), a static
path (`/img/cover.png`) or an HTTPS URL. Docusaurus resolves these images.
Generated cards live in `.cache/social/` and stay out of Git.

## Contributors page

`/community/contributors` and a page per contributor (`/community/contributors/<login>/`) are built from the repository's history and from GitHub: commits, reviews on merged pull requests, issues and discussions. Gather that data before building:

```bash
GITHUB_TOKEN=<token> pnpm contributors
```

It needs no special scopes, and a signed-in `gh` works in place of `GITHUB_TOKEN`. The data, and the pictures that are served with the site, go in `.cache/contributors/`; later runs fetch only what changed, and everything again once a week. Without the data the landing page is still built and says it has none. CI runs this step with the workflow's own token before `pnpm build`.

The rules (which tags are releases, how a commit scope maps to a part of OpenDAL, the titles, and who asked to be left out) are in `scripts/contributors/config.mjs`.

A number, once published, stays with its contributor. The production deploy sets `OPENDAL_CONTRIBUTORS_STRICT=true` and reads `community/contributors/numbers.json` from the latest `gh-pages` commit on `origin`. A successfully fetched tree without the file starts a new table. A failed fetch or an unreadable table stops the deploy. Local and preview builds use the live URL and fall back to their cached table. Someone added to `exclude` loses their card and picture in the next build, and their number is never reassigned.

The numbering table records commits already shown on unlinked cards. A new build can use those commits to preserve a number when GitHub links their author to an account. Numbers with ambiguous ownership in an older table stay reserved.

A name-based opt-out follows an account link when the build can tie the same author to a previously visible card or to the pre-link history cache. If both records are missing, use the contributor's GitHub login in `exclude` to remove the linked card.

## Dependencies

Generate dependencies by `npx license-checker --production --excludePrivatePackages --csv > DEPENDENCIES.node.csv`


## For content search

Since search plugin can not work with `pnpm start`, for testing please run `pnpm build && pnpm serve`.

## Staging previews

Committers can publish a live staging preview by pushing a branch named `preview/<name>` (where `<name>` uses lowercase letters, digits, and hyphens, and does not start with `v<digit>`) directly to `apache/opendal` and opening a pull request against `main`. The `Website Preview` workflow builds the website and publishes the static output to `site/<name>-staging`, which ASF infrastructure serves at `https://opendal-<name>.staged.apache.org/`. When the pull request is closed, the workflow deletes the corresponding `site/<name>-staging` branch automatically.
