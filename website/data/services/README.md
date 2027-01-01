# Community storage services

Add one `<scheme>.js` module per community-maintained storage backend.
The Services plugin lists it alongside built-in services and renders
`/services/<scheme>/`. Keep generated `../services.json` and the built-in
metadata in `../service-catalog.js` separate from these entries.

## Governance and ASF boundaries

Community services ship independently of Apache OpenDAL™ outside the Apache
Software Foundation (ASF):

- Community releases are not ASF releases and carry no ASF endorsement.
- The Apache OpenDAL PMC does not maintain, audit, endorse, provide user
  support, or handle security/CVE reports for listed community services.
- Never add a community service to the Download page or host community release
  artifacts on this website.
- Follow the [ASF Trademark Policy](https://www.apache.org/foundation/marks/):
  refer to `Apache OpenDAL™` on first mention with attribution and do not
  present a third-party service as an official Apache product.
- Apache OpenDAL maintainers may remove a listing if the package is yanked or
  unavailable, the repository is deleted or unmaintained, compatibility breaks
  without updates, or the project violates ASF trademark or conduct policies.

## Listing criteria

Only published packages are listed. Open a pull request that adds
`website/data/services/<scheme>.js` when the service:

- has a published release on a public package registry (`crates.io`, `pypi`, or
  `maven`) compatible with a released Apache OpenDAL version;
- has a public repository with an open-source license, a README, and an issue
  tracker;
- states in its README that it is community-maintained outside the ASF (not
  maintained or supported by the Apache OpenDAL PMC) and follows the ASF
  Trademark Policy;
- provides a verified quickstart of at most 15 non-blank code lines.

## How to submit

1. Copy [etcd.js](./etcd.js) to `website/data/services/<scheme>.js`, keeping
   the ASF 2.0 license header at the top.
2. Set `scheme` to the lowercase URI scheme (matching the file name), choose
   `category` from `object`, `file`, `protocol`, `saas`, `db`, or `kv`, set
   `title` to a short product name, and optionally set `icon` to a file under
   `website/static/img/services/`.
3. Fill in the remaining fields following the shared
   [community module format](../ecosystem/README.md#module-format), using
   `scheme` and `category` in place of `name` and `kind`. Set
   `package.published` to `true`, supply the real `package.version` and
   `links.registry`, and link only files that exist on the default branch.
4. Validate locally from `website/`:

   ```bash
   cd website
   pnpm test
   pnpm build
   ```

5. Open a pull request against `apache/opendal` (`main`). For `crates.io`
   packages, docs builds automatically refresh `package.version` and
   `compatibleOpendal` from the registry via `pnpm community-registry`.
   Keep the installation and quickstart together with `verifiedVersion`.
   Update them only after checking the example against that release.
