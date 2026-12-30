# Community storage services

Add one `<scheme>.js` module per community-maintained storage backend.
The Services plugin lists it alongside built-in services and renders
`/services/<scheme>/`. Keep generated `../services.json` and the built-in
metadata in `../service-catalog.js` separate from these entries.

Start with [aistore.js](./aistore.js), including the ASF license header.
Use the lowercase URI scheme as the file name and the `scheme` field. Choose
a `category` from `object`, `file`, `protocol`, `saas`, `db`, or `kv`.
Use a short product name for `title`. An optional `icon` names a file under
`static/img/services/`.

Follow the [community listing criteria and package format](../ecosystem/README.md)
for the remaining fields. Use `scheme` and `category` in place of `name` and
`kind`. Identify the independent maintainer, link the upstream code, and
verify the installation and quickstart against the stated OpenDAL version.
For an unpublished service, show how to install it from source, set
`package.published` to `false`, omit `package.version`, and set
`verifiedVersion` to `"unreleased"`.

Community services ship independently of Apache OpenDAL. Their releases
are not ASF releases. Run `pnpm test` and `pnpm build` from `website/` before
opening a pull request.
