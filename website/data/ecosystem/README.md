# Community ecosystem data

Each JavaScript module in this directory describes one community-maintained
project that builds on Apache OpenDAL™. The website renders every module as
`/ecosystem/<slug>/` and reuses the same data on `/ecosystem/`, `/services/`,
the Rust, Java, and Python guides, the landing page, and the `llms-*.txt`
files. `plugins/ecosystem-docs-plugin.js` validates the modules during every
build and in `pnpm test`.

These projects are governed and released by their own maintainers outside the
Apache Software Foundation (ASF). Listing a project here does not make it an
Apache project, an ASF release, or an endorsed dependency. Never add a
community project to the download page.

## Listing criteria

Open a pull request that adds `<slug>.js` when the project:

- builds on a released Apache OpenDAL package (the Rust crates or a binding);
- has a public repository with an open-source license, a README, and an issue
  tracker;
- states in its README that it is community-maintained outside the ASF and
  follows the [ASF trademark policy](https://www.apache.org/foundation/marks/);
- provides a quickstart that works with the version listed in the entry.

## Module format

The file name is the slug and must equal `name`. Start the file with the ASF
license header used by the other JavaScript files, then export one object:

```js
module.exports = {
  name: "opendalfs", // repository or package name
  title: "fsspec filesystem", // short human-readable title
  kind: "integration", // integration | service | tool
  language: "python", // rust | java | python | nodejs | go
  maintainer: "fsspec", // GitHub owner or team
  status: "community",
  summary: "One sentence describing what the project lets users do.",
  verifiedVersion: "0.4.0", // release the quickstart was checked against, or "unreleased"
  compatibleOpendal: "Python binding 0.48",
  package: {
    ecosystem: "pypi", // crates.io | maven | pypi
    coordinate: "opendalfs", // crate name, Maven groupId:artifactId, or PyPI name
    version: "0.4.0", // latest published version; omit while unpublished
    published: true,
    note: "Optional context about where the published version came from.",
  },
  links: {
    repo: "https://github.com/...", // required
    readme: "https://github.com/...", // required
    registry: "https://...", // required when published
    docs: "https://...", // API docs, optional
    releases: "https://...", // optional
    issues: "https://...", // optional
    files: [{ label: "opendalfs/_fs.py", url: "https://github.com/.../blob/main/opendalfs/_fs.py" }],
  },
  installation: [
    "A paragraph. Wrap identifiers in backticks to render them as `code`.",
    { language: "shell", code: "pip install opendalfs" },
  ],
  quickstart: [{ language: "python", code: "..." }],
};
```

Never invent a version or coordinate. Copy versions from the registry and
link only files that exist on the default branch. When a project has no
release, set `published: false`, omit `package.version`, and set
`verifiedVersion: "unreleased"`.

`installation` and `quickstart` are lists of blocks. A string is a paragraph;
an object `{ language, title?, code }` is a code block, where `title` labels a
file such as `Cargo.toml`. Write code in template literals and escape `${` as
`\${`. Each list needs at least one code block. The quickstart code must come
from the upstream README or examples and may contain at most 15 non-blank
lines.
