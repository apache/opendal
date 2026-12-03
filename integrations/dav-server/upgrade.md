# Unreleased

## Upgrade `dav-server` to v0.12

`dav-server-opendalfs` now uses `dav-server` 0.12. Update any direct
`dav-server` dependency from `0.11` to `0.12` so your application and
`OpendalFs` use the same `DavFileSystem` trait. Use the integration's
re-export to import types from its version of `dav-server`.

```diff
-use dav_server::{davpath::DavPath, fs::DavFileSystem};
+use dav_server_opendalfs::dav_server::{davpath::DavPath, fs::DavFileSystem};
```

## Upgrade OpenDAL to v0.60

When upgrading to a `dav-server-opendalfs` release built on `opendal-core`
0.60, update your direct `opendal` or `opendal-core` dependency to `0.60`
so `OpendalFs::new` receives the matching `Operator` type.
