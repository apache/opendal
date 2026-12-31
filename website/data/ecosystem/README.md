# Community ecosystem data

Each JavaScript module in this directory describes one community-maintained
project that builds on Apache OpenDAL™. The website renders every module as
`/ecosystem/<slug>/` and reuses the same data on `/ecosystem/`,
the Rust, Java, and Python guides, the landing page, and the `llms-*.txt`
files. `plugins/ecosystem-docs-plugin.js` validates the modules during every
build and in `pnpm test`.

## Governance and ASF boundaries

These projects are governed and released by their own maintainers outside the
Apache Software Foundation (ASF):

- Listing a project here does not make it an Apache project, an ASF release, or
  an endorsed dependency.
- The Apache OpenDAL PMC does not maintain, audit, endorse, provide user
  support, or handle security/CVE reports for listed community projects.
- Never add a community project to the Download page or host community release
  artifacts on this website.
- Projects must follow the
  [ASF Trademark Policy](https://www.apache.org/foundation/marks/): use
  `Apache OpenDAL™` on first mention with attribution and do not name or
  present a third-party project as an official Apache product.
- Apache OpenDAL maintainers may remove a listing if the package is yanked or
  unavailable, the repository is deleted or unmaintained, compatibility breaks
  without updates, or the project violates ASF trademark or conduct policies.

## Listing criteria

Only published packages are listed. Open a pull request that adds
`website/data/ecosystem/<slug>.js` when the project:

- has a published release on a public package registry (`crates.io`, `pypi`, or
  `maven`) that builds on a released Apache OpenDAL crate or binding;
- has a public repository with an open-source license, a README, and an issue
  tracker;
- states in its README that it is community-maintained outside the ASF (not
  maintained or supported by the Apache OpenDAL PMC) and follows the ASF
  Trademark Policy;
- provides a verified quickstart of at most 15 non-blank code lines that works
  with the listed version.

## How to submit

1. Copy an existing entry such as [opendalfs.js](./opendalfs.js) or
   [object_store_opendal.js](./object_store_opendal.js) to
   `website/data/ecosystem/<slug>.js`, keeping the ASF 2.0 license header at
   the top.
2. Fill in the module fields from the real package registry and default branch
   of the upstream repository (never invent versions, coordinates, or file
   links).
3. Validate locally from `website/`:

   ```bash
   cd website
   pnpm test
   pnpm build
   ```

4. Open a pull request against `apache/opendal` (`main`). For `crates.io`
   packages, docs builds automatically refresh `package.version` and
   `compatibleOpendal` from the registry via `pnpm community-registry`.
   Keep the installation and quickstart together with `verifiedVersion`.
   Update them only after checking the example against that release.

## Module format

The file name is the slug and must equal `name`. Start the file with the ASF
license header used by the other JavaScript files, then export one object:

```js
module.exports = {
  name: "opendalfs", // repository or package name
  title: "fsspec filesystem", // short human-readable title
  kind: "integration", // integration | extension | tool
  language: "python", // ID from ../bindings.js
  maintainer: "fsspec", // GitHub owner or team
  status: "community",
  summary: "One sentence describing what the project lets users do.",
  verifiedVersion: "0.4.0", // published release the quickstart was checked against
  compatibleOpendal: "Python binding 0.48",
  package: {
    ecosystem: "pypi", // crates.io | maven | pypi
    coordinate: "opendalfs", // crate name, Maven groupId:artifactId, or PyPI name
    version: "0.4.0", // latest published version
    published: true, // must be true; unpublished packages are not listed
    note: "Optional context about where the published version came from.",
  },
  links: {
    repo: "https://github.com/...", // required
    readme: "https://github.com/...", // required
    registry: "https://...", // required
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

`installation` and `quickstart` are lists of blocks. A string is a paragraph;
an object `{ language, title?, code }` is a code block, where `title` labels a
file such as `Cargo.toml`. Write code in template literals and escape `${` as
`\${`. Each list needs at least one code block. The quickstart code must come
from the upstream README or examples and may contain at most 15 non-blank
lines.
