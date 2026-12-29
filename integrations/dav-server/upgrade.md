# Unreleased

## Upgrade `dav-server` to v0.12

`dav-server-opendalfs` now uses `dav-server` 0.12. To use the same
`DavFileSystem` trait as `OpendalFs`, update any direct `dav-server` dependency
from `0.11` to `0.12` or import the types through the integration's re-export.

```diff
-use dav_server::{davpath::DavPath, fs::DavFileSystem};
+use dav_server_opendalfs::dav_server::{davpath::DavPath, fs::DavFileSystem};
```

## Upgrade OpenDAL to v0.60

When upgrading to a `dav-server-opendalfs` release built on `opendal-core`
0.60, update your direct `opendal` or `opendal-core` dependency to `0.60`
so `OpendalFs::new` receives the matching `Operator` type.

## `PUT` under a missing parent collection returns `409 Conflict` (v0.9.0)

Per RFC 4918 §9.7.1, a new nested `PUT` whose parent collection does not exist
now returns `409 Conflict` on all backends, including backends without
`create_dir`. Callers should create the parent collection first (for example
via `MKCOL`) where `create_dir` is supported, or ensure the prefix already
exists. Overwriting an existing nested resource continues to work even when the
parent collection cannot be detected.
