# Unreleased

## Update raw I/O adapters in Rust 0.61

- Replace the GCS-specific `raw::oio` checkpoint helpers with
  `session_write_resume_token` and `session_write_resume_state`.
  Use a nonempty session identifier.
  The serialized session variant and field names changed. Finish outstanding
  GCS uploads before upgrading or restart them if an old checkpoint fails to deserialize.
- Use a local buffer or pool in place of `FlexBuf` and `PooledBuf`. Implement
  `oio::Copy` directly in place of `BlockCopy` and `BlockCopier`.
  Use `()` for a completed copy with unknown metadata in place of
  `OneShotCopier::completed()`.
- Keep the underlying reader if you need it after constructing a
  `PositionReader` or `StreamReader`. Neither exposes `into_inner()` anymore.
  Wrap `Bytes` in `Buffer` to use it as a `ReadStream`.
  Build an `oio::Entry` with its final path instead of calling `set_path()`.
- Implement `WriteDyn::write_source_dyn` directly or implement `Write`
  to use its default. Multipart writers that support native copy must
  override `MultipartWrite::check_copy_part` alongside `copy_part`.
  The default check returns `Unsupported` before starting an upload.
- Handle positional write errors at `write` as well as `close`. Discard
  writers after successful close or abort. A partial batch delete now
  returns temporary errors to the caller. Retry the failed operation on
  the same deleter or configure `RetryLayer`.

## Migrate signing errors and metadata checksums in Rust 0.61

- Rust 0.61 removes `opendal_core::raw::with_request_signing_failure`.
  Use `opendal_reqsign::new_request_sign_error` for signing failures.
  `opendal-reqsign` now maps `ReqsignErrorKind::PermissionDenied` to
  `ErrorKind::Unexpected` and preserves retryability. Recursive and glob
  listings still propagate these failures.
- Rust 0.61 removes `opendal_core::raw::metadata_with_checksum`. To add a
  missing checksum, call `Metadata::into_builder()`, set the checksum with
  `MetadataBuilder::checksum`, then call `build()`. The builder panics if
  the compact metadata block exceeds `u16::MAX` bytes, including when
  `CacheLayer` inherits a checksum.

## Pass concrete options to the Rust 0.61 operator

Pass `CopyOptions` to `Operator::copy_options` and `Operator::copier_options`,
`RenameOptions` to `rename_options`, and `RestoreOptions` to `restore_options`.
Call `.into()` explicitly if you use a custom options type. Replace
`Operator::from_inner(service)` with
`Operator::from_parts(OperationContext::default(), service)`.

## Build raw operation arguments in Rust 0.61

For `OpList`, `OpRead`, `OpStat`, and `OpRestore`, replace `From` and `.into()`
with `Op*::from_options(&capability, options)?`. For `ReaderOptions`, use
`OpRead::from_reader_options(&capability, options)?`. These constructors
validate capabilities and return `ConfigInvalid` when options exceed the
compact storage limit.

Set the following fields before constructing raw arguments.

- Set `ListOptions::limit` to `None` in place of `OpList::without_limit`.
- `CopyOptions::replace_metadata` replaces `OpCopy::with_replace_metadata`.
- `RenameOptions::if_not_exists` replaces `OpRename::with_if_not_exists`.
- `ListOptions::glob` replaces `OpList::with_glob`.
- `WriteOptions::content_language` replaces `OpWrite::with_content_language`.
- `DeleteOptions::version` replaces the hidden `OpDelete::into_version`.

Replace the hidden `OpWrite::into_content_type` and `OpCompose::into_content_type` with `OpWrite::with_content_type` and `OpCompose::with_content_type`. Both return `Result<Self>` and report `ErrorKind::ConfigInvalid` if the compact block exceeds `u16::MAX` bytes. `MimeGuessLayer` propagates this error on writes and compositions.

## Move per-request deadlines to the HTTP transport in Rust 0.61

Remove `Execute::timeout()` from custom executors and wrappers. Executors
schedule tasks and can still provide timers through `Execute::sleep`.

`TimeoutLayer` now uses only `apply_service`. It bounds each asynchronous service
or I/O body method, including the time `close` spends waiting for outstanding
parts. It no longer sets a separate deadline for each background write or copy
task. For per-request deadlines, including individual part uploads and copies,
configure your `HttpTransport` (for example, the reqwest `timeout` option).

## Abort partial writer copies in Rust 0.61

`Writer::copy_from` and `Writer::copy_from_options` now follow `Writer::write`.
If the call fails or is cancelled after the writer accepts any bytes, including
buffered bytes, call `abort()` and restart with a new writer. Repeating the
same call no longer resumes the copy. The writer remains usable if it accepted
no bytes from that call. Copies with a read limit always stream through the client.

The internal `OpRead::same_read` comparison used for resumption was removed.
It was crate-private and requires no downstream code change.

## Simplify the raw read checksum hint in Rust 0.61

Rust 0.61 removes four `raw::OpRead` methods from 0.60. Use `checksum()` in
place of `checksum_for_range()` and `with_checksum(true)` in place of
`with_checksum_for_zero_offset()` or `with_required_checksum_for_zero_offset()`.
The hint applies to every range. Configure strict verification on `ChecksumLayer`
instead of checking `requires_checksum_for_zero_offset()` in a service or layer.

`CacheLayer` reuses fresh metadata within its TTL even when it lacks a checksum.
A strict whole-object read then returns `Unsupported`.

## Provide a Reqsign crypto provider for GHAC v2 in Rust 0.61

`opendal-service-ghac` now computes the cache service v2 version SHA-256 digest
through the configured Reqsign `CryptoProvider` instead of a direct `sha2`
dependency. When cache service v2 is active (`ACTIONS_CACHE_SERVICE_V2` set on
non-GHES hosts), `Operator::new` returns `ErrorKind::ConfigInvalid` even for
read-only callers unless a Reqsign `CryptoProvider` is available:

- With default `opendal` features and `services-ghac` enabled on `opendal`,
  `reqsign-default-crypto` supplies the provider automatically because
  `services-ghac` activates `opendal-reqsign`.
- With `opendal` using `--no-default-features --features services-ghac`, enable
  `reqsign-default-crypto` alongside `services-ghac` (or enable
  `opendal-reqsign/default-crypto`, or call
  `opendal_reqsign::reqsign_core::crypto::install_default` before building the
  operator).
- If you depend directly on `opendal-service-ghac`, including alongside default
  `opendal` without a signing service enabled on the facade, `opendal`'s
  `reqsign-default-crypto` feature only forwards `opendal-reqsign?/default-crypto`
  when `opendal` activates `opendal-reqsign`. Enable `services-ghac` and
  `reqsign-default-crypto` on `opendal`, enable `opendal-reqsign/default-crypto`
  directly, or call `opendal_reqsign::reqsign_core::crypto::install_default`
  before building the operator.

## Remove emulated `copy` and `rename` from `services-postgresql` in Rust 0.61

`opendal-service-postgresql` no longer advertises `copy`, `rename`, or `rename_with_if_not_exists` and returns `ErrorKind::Unsupported` for both operations. PostgreSQL does not provide native storage copy or rename primitives; emulating them with SQL transactions, isolation-level overrides, and post-failure probes falls outside OpenDAL's service adapter boundary. Callers that need to copy or move objects on PostgreSQL should read and write explicitly or manage SQL transactions directly.

## Move heavy and standalone crates to `opendal-contrib` in Rust 0.61

The following crates have been moved out of `apache/opendal` into community-supported repositories under [`opendal-contrib`](https://github.com/opendal-contrib) (keeping their existing crates.io names) and removed from the `opendal` facade crate's features and automatic scheme registration:

- `opendal-service-hf3fs` (`services-hf3fs`) → [opendal-contrib/opendal-service-hf3fs](https://github.com/opendal-contrib/opendal-service-hf3fs). For filesystem-only access on a mounted 3FS directory without USRBIO, use the built-in `fs` service instead. Note that published `opendal-service-hf3fs 0.60.0` delegated root deletion to `fs` (clearing children under the configured root); the community `main` branch rejects deleting the configured root.
- `opendal-service-rocksdb` (`services-rocksdb`) → [opendal-contrib/opendal-service-rocksdb](https://github.com/opendal-contrib/opendal-service-rocksdb)
- `opendal-service-foundationdb` (`services-foundationdb`) → [opendal-contrib/opendal-service-foundationdb](https://github.com/opendal-contrib/opendal-service-foundationdb)
- `opendal-service-surrealdb` (`services-surrealdb`) → [opendal-contrib/opendal-service-surrealdb](https://github.com/opendal-contrib/opendal-service-surrealdb)
- `opendal-service-git` (`services-git`) → [opendal-contrib/opendal-service-git](https://github.com/opendal-contrib/opendal-service-git)
- `opendal-service-etcd` (`services-etcd`) → [opendal-contrib/opendal-service-etcd](https://github.com/opendal-contrib/opendal-service-etcd)
- `opendal-service-compfs` (`services-compfs`), `opendal-executor-compio`, and `opendal-http-transport-cyper` → [opendal-contrib/opendal-compio](https://github.com/opendal-contrib/opendal-compio)
- `opendal-service-mongodb` (`services-mongodb`) and `opendal-service-gridfs` (`services-gridfs`) → [opendal-contrib/opendal-service-mongodb](https://github.com/opendal-contrib/opendal-service-mongodb)
- `opendal-service-sqlite` (`services-sqlite`) → [opendal-contrib/opendal-service-sqlite](https://github.com/opendal-contrib/opendal-service-sqlite)
- `opendal-service-mini-moka` (`services-mini-moka`) → [opendal-contrib/opendal-service-mini-moka](https://github.com/opendal-contrib/opendal-service-mini-moka)
- `opendal-service-sled` (`services-sled`) → [opendal-contrib/opendal-service-sled](https://github.com/opendal-contrib/opendal-service-sled)
- `opendal-service-cacache` (`services-cacache`) → [opendal-contrib/opendal-service-cacache](https://github.com/opendal-contrib/opendal-service-cacache)
- `opendal-service-persy` (`services-persy`) → [opendal-contrib/opendal-service-persy](https://github.com/opendal-contrib/opendal-service-persy)
- `opendal-service-vercel-artifacts` (`services-vercel-artifacts`) and `opendal-service-vercel-blob` (`services-vercel-blob`) → [opendal-contrib/opendal-vercel](https://github.com/opendal-contrib/opendal-vercel)
- `opendal-service-cloudflare-kv` (`services-cloudflare-kv`) and `opendal-service-d1` (`services-d1`) → [opendal-contrib/opendal-cloudflare](https://github.com/opendal-contrib/opendal-cloudflare)
- `opendal-service-dbfs` (`services-dbfs`) → [opendal-contrib/opendal-service-dbfs](https://github.com/opendal-contrib/opendal-service-dbfs)
- `opendal-service-lakefs` (`services-lakefs`) → [opendal-contrib/opendal-service-lakefs](https://github.com/opendal-contrib/opendal-service-lakefs)
- `opendal-layer-async-backtrace` (`layers-async-backtrace`) → [opendal-contrib/opendal-layer-async-backtrace](https://github.com/opendal-contrib/opendal-layer-async-backtrace)

To continue using any of these crates, depend on the standalone crate directly alongside `opendal-core` (or `opendal`) and construct operators via `Operator::new(...)`, or register the scheme on `OperatorRegistry` for `Operator::from_uri` / `Operator::via_iter`. Language bindings (Python, Java, Node.js, .NET, C, and Go) also drop built-in support for these services in their next breaking releases; cross-language extension loading is planned via `opendal-bridge`.

## Use ASCII hosts and the unified HTTP endpoint parser

`opendal-core` and `opendal-service-s3` no longer use `url` or perform IDNA
conversion. Supply ASCII hosts in `OperatorUri` and HTTP endpoints. For example,
use `xn--bcher-kva.example` for `bücher.example`. Raw Unicode and percent-encoded
hosts now return `ConfigInvalid`. `OperatorUri` lowercases hosts for HTTP,
HTTPS, WS, WSS, FTP and file URLs.
Other schemes preserve case in opaque names such as `Orders.db` in
`sqlite://Orders.db/kv`.
An explicit port must be a decimal number from 0 to 65535. For Windows drives,
use `file:///C:/data` so the drive belongs to the path.

COS, OBS and OSS now return `ConfigInvalid` at build time for endpoints with
a non-root path, including OSS presign endpoints. OBS also rejects non-default
ports. Remove these previously ignored components from your endpoints. Use
`root` for an object key prefix.

For service authors, replace `raw::validate_http_endpoint`,
`raw::parse_http_endpoint_url` and one-argument `raw::parse_http_endpoint` calls
with `raw::parse_http_endpoint(input, default_scheme)`. Pass `None` to require
an explicit HTTP(S) scheme or `Some(http::uri::Scheme::HTTPS)` to default bare
hosts to HTTPS. The resulting `http::Uri` retains explicit ports and has no
trailing slash on non-root paths. Use `raw::format_http_endpoint(&uri)` for
a base string without a trailing slash, including at the root.

`HttpUri` moved to `raw::RedactedHttpUri`. Custom HTTP transports can now call
`HttpRedirect::original_uri()` and `HttpRedirect::redacted_uri()` directly.
Remove the intermediate `.uri()` call and use the redacted value for diagnostics.

## Remove the `services-memory` feature in Rust 0.61

Remove `services-memory` from the feature lists for `opendal` and `opendal-core`
in `Cargo.toml` and from Cargo commands. Both crates include Memory even with
`default-features = false`.

## Switch the default Reqsign crypto provider to AWS-LC in Rust 0.61

OpenDAL now uses Reqsign 0.22 (`reqsign-core` 4.1) and selects AWS-LC
(`reqsign-crypto-aws-lc-rs`) as the default signing `CryptoProvider` on native
targets (`not(target_arch = "wasm32")`). This reuses the `aws-lc-rs`
dependency already pulled in by `reqwest`'s default Rustls provider and removes
RustCrypto crates from default native builds.

- `opendal-reqsign` exposes only `default-crypto` (and the `opendal` facade
  exposes `reqsign-default-crypto`, included in `default`). Provider-specific
  features such as `reqsign-rustcrypto` and service-specific features
  (`reqsign-service`, `reqsign-azure`, `reqsign-google`) are removed.
- On native targets, `default-crypto` binds AWS-LC (`reqsign-crypto-aws-lc-rs`),
  which requires 2048–8192-bit RSA keys and does not support MD5, returning
  `ErrorKind::ConfigInvalid` for MD5 signing such as Upyun (tracked upstream in
  [apache/reqsign#1241](https://github.com/apache/reqsign/issues/1241)).
- On `wasm32`, `default-crypto` binds `reqsign-crypto-rustcrypto` with its
  minimal default algorithms (SHA-1, SHA-256, and HMAC).
- To use a different provider (for example, `reqsign-crypto-rustcrypto` on
  native targets, MD5 for Upyun, or `reqsign-crypto-boring`), disable default
  features and install your provider once at startup with
  `opendal_reqsign::reqsign_core::crypto::install_default`. An installed
  provider always takes precedence over `default-crypto`.

## Use the separate blocking crate in Rust 0.61

If you enable the `blocking` feature on `opendal`, keep using
`opendal::blocking`. The facade now re-exports `opendal-blocking`.

If you depend directly on `opendal-core`, remove its `blocking` feature and
add `opendal-blocking` at the same version. Replace the old module import
with `use opendal_blocking as blocking;`. Construct `blocking::Operator`
while a Tokio runtime is entered and keep the runtime alive during use.

Blocking writes continue to accept `impl Into<opendal_core::WriteInput>`,
including buffers, async or blocking reader ranges, and `WriteInput`.

## `FastmetricsLayer` uses `fastmetrics` 0.8 in Rust 0.61

If you pass a `Registry` to `FastmetricsLayerBuilder::register`, update your
application's `fastmetrics` dependency from 0.7 to 0.8. Keep the same
`use fastmetrics::registry::Registry;` import. A `Registry` from 0.7 no longer
matches the method signature.

## Replace `auto-simulate` and `SimulateLayer` with `Fallbacks` in Rust 0.61

The `auto-simulate` Cargo feature in `opendal` and `opendal-core` and the
public `layers::SimulateLayer` type have been removed. Client-side fallbacks
are now configured per operator through [`Fallbacks`][crate::Fallbacks] and
[`Operator::with_fallbacks`][crate::Operator::with_fallbacks], as well as the
`fallbacks` and `fallbacks.<name>` registry/URI options.

All five client-side fallbacks (`dir_stat`, `suffix_read`, `recursive_list`,
`glob_list`, and `recursive_delete`) remain enabled by default across Rust and
language bindings. Core path and prefix-listing contracts (`stat("/")`
synthesis, rejecting `stat("file/")` with `NotFound`, and non-recursive
`list("prefix")`) now live in `CompleteLayer` and hold even with
`Fallbacks::none()`.

- Remove `"auto-simulate"` from `Cargo.toml` feature lists.
- If you previously disabled default features to turn off simulation, call
  `op.with_fallbacks(Fallbacks::none())` or pass `fallbacks=none` in URI/map
  configuration.
- Replace `.layer(SimulateLayer::default().with_...)` with
  `.with_fallbacks(Fallbacks::default().with_...)` (renaming `with_stat_dir` to
  `with_dir_stat`, `with_read_with_suffix` to `with_suffix_read`,
  `with_list_recursive` to `with_recursive_list`, `with_list_glob` to
  `with_glob_list`, and `with_delete_recursive` to `with_recursive_delete`).
- Simulated recursive deletion now returns `ErrorKind::Unsupported` when
  combined with `version`, `if_match`, `if_none_match`, `if_version_match`, or
  `if_version_not_match` instead of forwarding that precondition to each listed
  child.

## Share asyncband 0.9 semaphores with `ConcurrentLimitLayer` in Rust 0.61

If you pass an `Arc<Semaphore>` to `ConcurrentLimitLayer::with_semaphore` or
any `with_*_semaphore` method, upgrade your dependency to
`asyncband = { version = "0.9", features = ["semaphore"] }`. An
`Arc<Semaphore>` from asyncband 0.8 no longer implements `ConcurrentLimitSemaphore`.
Calls to `ConcurrentLimitLayer::new(permits)` need no changes.

## Use `opendal-reqsign` for request signing in Rust 0.61

The `opendal` facade no longer re-exports `opendal::reqsign_core`. Add
`opendal-reqsign` at the same version as `opendal` and import
`opendal_reqsign::reqsign_core`, or depend directly on `reqsign-core` 4.

With default features, `opendal` supplies the default signing crypto provider
(AWS-LC on native targets, RustCrypto on `wasm32`) when you enable a signing
service such as `services-s3`. Builds without signing services no longer pull
in Reqsign by default. With defaults disabled, enable `reqsign-default-crypto`
or install a process-wide provider before building the operator.

If you combine default `opendal` with a direct dependency on `opendal-service-s3`,
the service alone no longer activates the facade's fallback. Enable `services-s3`
on `opendal`, enable `opendal-reqsign/default-crypto`, or call
`opendal_reqsign::reqsign_core::crypto::install_default` before building the
operator.

If your Aliyun Drive build previously left `opendal-core/reqsign` disabled
(for example, the standalone service or `--no-default-features --features services-aliyun-drive`),
handle `ConfigInvalid` instead of `Unexpected` when Reqsign rejects a malformed
access token locally during signing. Server response handling is unchanged.

For split crates, replace `opendal_core::reqsign_core` with
`opendal_reqsign::reqsign_core`. The new crate provides the former
`opendal-core/reqsign` support without any features and exposes `default-crypto`
for OpenDAL's default provider.

Service authors should replace `raw::reqsign_context()` with
`opendal_reqsign::context()` and import `new_request_sign_error`,
`new_request_credential_error`, and `new_crypto_provider_missing_error` from
`opendal_reqsign`. Wrap an `HttpTransporter` in `opendal_reqsign::HttpSendAdapter`
or a cached signer's `WeakHttpTransporter` in `opendal_reqsign::WeakHttpSendAdapter`
before passing it to `Context::with_http_send`.

## Use the community repositories for Rust integrations in 0.61

Starting with OpenDAL 0.61, Apache OpenDAL no longer ships these four integration
crates. Their maintainers release them independently outside the Apache Software
Foundation. The crates.io names stay the same.

| Former source directory | New repository |
| --- | --- |
| `integrations/dav-server` | [`dav-server-opendalfs`](https://github.com/opendal-contrib/dav-server-opendalfs) |
| `integrations/object_store` | [`object_store_opendal`](https://github.com/opendal-contrib/object_store_opendal) |
| `integrations/parquet` | [`parquet_opendal`](https://github.com/opendal-contrib/parquet_opendal) |
| `integrations/unftp-sbe` | [`unftp-sbe-opendal`](https://github.com/opendal-contrib/unftp-sbe-opendal) |

If you use a path or Git dependency on the Apache repository, switch to a
published crate version or pin a revision from its new repository. Check the
integration's Cargo manifest before upgrading. To pass an operator between
crates, select a release that uses the same compatible version of `opendal` or
`opendal-core` as your application. For example, `object_store_opendal` 0.61.0
uses `opendal` 0.60. Keep that pairing until you choose a compatible upgrade.

## Migrate OneDrive copies in Rust 0.61

OneDrive no longer advertises the `copy` capability. `Operator::copy` and
`Operator::copier` return `ErrorKind::Unsupported`. To keep data on the server,
call [Microsoft Graph driveItem copy](https://learn.microsoft.com/en-us/graph/api/driveitem-copy?view=graph-rest-1.0)
and monitor the URL in the `Location` response header until the job finishes.
Alternatively, read the source and write the destination through OpenDAL.
This transfers the data through your client.

## Generate block IDs in storage services in Rust 0.61

Applications using `Operator` need no changes. `opendal-core` no longer depends
on `uuid`. If your service generates UUIDs, depend on `uuid` directly with
the `v4` feature. Enable `js` for browser Wasm targets.

Implement `fn new_block_id(&self) -> String` on `raw::oio::BlockWrite`.
Generate a fresh, nonempty ID for each block that
is unique across concurrent uploads and process restarts. `BlockWriter` keeps
that ID for retries. Replace the `Uuid` and `Vec<Uuid>` arguments as follows
(using async implementation signatures).

```text
// BlockWrite
async fn write_block(&self, block_id: &str, size: u64, body: Buffer) -> Result<()>
async fn complete_block(&self, blocks: &[(String, u64)]) -> Result<Metadata>
async fn abort_block(&self, blocks: &[(String, u64)]) -> Result<()>
```

Each pair contains the service ID and byte length in source order. Commit
all pairs on completion. Abort can receive unconfirmed blocks as well.
Resumable writers with format constraints should override
`fn validate_block_id(&self, block_id: &str) -> Result<()>` on `BlockWrite`
and return `ErrorKind::ConfigInvalid` locally for incompatible checkpoint IDs.
Azure Blob keeps UUID text in checkpoints and sends the Base64 encoding of
the 16 UUID bytes in requests.

## Resume multipart writes in Rust 0.61

Save the `WriteResumeToken` from `Writer::resume_token()` as writes
progress. Persist it privately with any `serde` format. Deserialize the
checkpoint, seek the unchanged source to `token.offset()` and reopen the
same destination with `writer_with(path).resume_token(token)`. Replay the
remaining bytes and close. Reopening checks the token locally. A stale
upload can fail on a later write or close.

Existing writes without checkpoints need no changes. Only incremental
writers accept checkpoints. Chunk size and concurrency can change on
restart.

Direct implementations of `raw::oio::WriteDyn` must implement
`resume_token_dyn(&self) -> Result<Option<WriteResumeToken>>`. Typed
`raw::oio::Write` implementations inherit an unsupported default.
Restore checkpoints in the synchronous write factory. Transparent wrappers
must forward `resume_token` or clear `write_with_resume_token`. Include the
saved offset in final size checks and count only new bytes in transfer metrics.

## Choose Rust futures adapters in 0.61

The `opendal` crate enables the `futures` feature by default. If you depend
directly on `opendal-core` or disable the facade's defaults, enable `futures`
to use the `Stream`, `Sink`, and asynchronous I/O adapters or stream-based
deletion methods. Blocking I/O works independently.

`Lister::next` and `BufferStream::next` now return `Result<Option<T>>`.
Use `while let Some(item) = stream.next().await? { ... }`. For the previous
`Option<Result<T>>` order, call `StreamExt::next(&mut stream)` explicitly
with the `futures` feature enabled.

`BufferStream` now yields a permanent read error once and then terminates.
Handle the error when it occurs. Subsequent calls to `BufferStream::next`
return `Ok(None)`, including after a `ChecksumMismatch`.

HTTP transports now implement `HttpBodyStream::poll_next` for their body
streams. `HttpBody::new`, `map_inner`, and `into_stream` use this trait.
Use `HttpBody::empty()` or `HttpBody::from_buffer(buf)` for fixed bodies.

## Stream suffix reads in Rust 0.61

Without a `content_length_hint`, OpenDAL streams a suffix even when you set
`chunk`. Supply the full object length to split the suffix into forward
ranges. Handle errors from opening the suffix when consuming the stream
or async reader.

For suffix seeks outside the current buffer or relative to the end, supply
`content_length_hint` if the service provides neither read metadata nor
`stat`. These seeks now return `std::io::ErrorKind::Unsupported` when the
length is unavailable.

When a file grows, create a new `Reader` to read through the new end with
`chunk` enabled. Open-ended chunked reads use the cached length for the
entire read.

Custom readers should remove `raw::oio::Read::check_range` and
`raw::oio::ReadDyn::check_range_dyn` implementations. Routing layers should
call `OpRead::check_range` with the target capability in `open` and `read`.
Remove calls to `OpStat::is_suffix_length_lookup` and validate each stat
against the target's stat capabilities.

## Stream writes from Rust readers

Operator write methods now accept `impl Into<WriteInput>`. Existing `Into<Buffer>` arguments still work. Code naming the underlying `FutureWrite` argument tuple must replace `(WriteOptions, Buffer)` with `(WriteOptions, WriteInput)`. Incremental writers still accept buffers.

Native WebDAV and remoteStorage accept `(reader, start..end)` as one PUT regardless of chunk settings. Native OneDrive accepts `(reader, start..end)` in one PUT up to 4 MiB and streams larger inputs as sequential upload-session fragments regardless of chunk settings. Native S3 sends one PUT up to the effective chunk size and schedules larger inputs as independent multipart ranges. Choose a chunk size large enough for at most 10,000 parts. Streamed input rejects append, explicit or required write checksums and S3 `checksum_algorithm` before I/O. Pin the source version or ETag, or keep it unchanged until completion. Use separate source and destination concurrency pools. Replaying an ambiguous write can create another version or fail a condition after an earlier successful commit. Metadata updates can fail after the PUT has committed.

Native Swift streams reader ranges up to the effective chunk size in one PUT. For larger ranges, it uploads independent segments and commits a Static Large Object (SLO) manifest.

The filesystem service (`fs`) also accepts reader ranges with `direct_io` disabled. Without `atomic_write_dir`, a source failure can leave a partial file. For large transfers with `TimeoutLayer`, set `chunk` to split the range or increase the write deadline with `with_operation_timeout`.

SFTP accepts `(reader, start..end)` and streams sequential ranges when you set `chunk`. Opening the destination creates or truncates it, even for an empty range. A failure can leave a partial file.

FTP accepts `(reader, start..end)` and streams the range in order to a temporary file, then renames it to the destination.

HDFS Native accepts `(reader, start..end)` and streams the range in order to the open HDFS file. Opening the destination creates or truncates it, and a failure after opening can leave a partial file.

WebHDFS accepts `(reader, start..end)`. With `atomic_write_dir`, it streams the range to temporary files, one per chunk, before it replaces the target. Without it, the range goes directly to the target, and a failure can leave a partial file.

Native Azure Blob Storage (`azblob`) accepts `(reader, start..end)`. Non-empty ranges are staged as blocks (up to 4,000 MiB per block and 50,000 blocks per blob) and committed with `PutBlockList`; empty ranges use a single empty `PutBlob`. Streamed writes reject append, resume tokens, and write checksums before I/O.

Native Google Cloud Storage (`gcs`) accepts `(reader, start..end)`. Unconditional ranges up to the effective chunk size use one JSON media request or, with object metadata or `default_storage_class`, a JSON resumable session. Larger unconditional ranges use XML multipart uploads (up to 10,000 parts). Conditional writes stream sequentially through the JSON media or resumable upload API in 8 MiB chunks (`if_version_not_match` always uses a resumable upload session). Streamed writes reject append, resume tokens, and write checksums before I/O. Unconditional media and XML multipart uploads mark unknown commit outcomes (lost headers, broken response bodies, gateway 5xx errors, and canceled closes) persistent so `RetryLayer` does not replay them, while preserving retries for pre-dispatch failures and explicit HTTP 429 (`RateLimited`) rejections.

Dropping a write future can leave an unfinished multipart upload.

Custom HTTP transports must implement single-hop `fetch_stream` for pull writes. Custom raw writers and wrapping layers must implement or forward `write_source` (`write_source_dyn` for direct dynamic implementations). The typed `Write::write_source` default returns `Unsupported`. Raw source methods take `Arc<dyn oio::ReadDyn>` and an absolute range. Wrap the reader to intercept replays and call `oio::Read::open` on every attempt, checking the exact length through EOF. Browser streaming and prebuilt reqwest clients with opaque redirect policies are unsupported.

## Forward list checkpoints in custom services and layers

In Rust 0.61, direct implementations of `raw::oio::ListDyn` must implement
`resume_token_dyn(&self) -> Result<Option<String>>`. Implementations of
`raw::oio::List` inherit an `Unsupported` default. Transparent wrappers should
forward `resume_token()` to the inner lister. Clear `list_with_resume_token`
if a layer replaces listing and cannot restore the position.

Existing `ListOptions::default()` calls need no changes. To resume, pass a
saved `Lister::resume_token()` value in `ListOptions::resume_token` and omit
`start_after`. Check the effective capability first. S3 supports this for
general-purpose buckets with no `provider` set, including version listings.

## Remove remaining no-op service config options

The following deprecated no-op config fields and matching builder methods have
been removed:

- **WebDAV**: `disable_copy` (config field only), `enable_user_metadata`, and
  `enable_conditional_read`
- **SFTP**: `control_directory` and `enable_copy`
- **Azblob**: `batch_max_operations`
- **COS**, **OBS**, and **OneDrive**: `enable_versioning`
- **HDFS** and **HDFS Native**: `enable_append`

None of these options changed runtime behavior. Remove typed field references
and builder calls in Rust, the removed builder calls in Java, the removed
`TypedDict` keys in Python, the removed init properties in .NET, and the
removed TypeScript config properties in Node.js:

```diff
-opendal::services::Azblob::default().batch_max_operations(100)
+opendal::services::Azblob::default()
```

Config maps and URIs that still carry these legacy keys remain accepted and
ignored, with unchanged runtime capabilities. Java `ServiceConfig` constructors
are private, so Java callers drop only the removed builder calls.

## Move SFTP timeouts to layers in Rust 0.61

Remove `acquire_timeout` and `connect_timeout` from SFTP configuration,
Rust builder calls and Python options. Remove `acquireTimeout` and
`connectTimeout` in Java and `AcquireTimeout` and `ConnectTimeout` in .NET.
String options with these names no longer enforce deadlines.

SFTP no longer sets a ten-second deadline per pool wait or setup stage.
In Rust, apply `TimeoutLayer::new().with_timeout(limit).with_io_timeout(limit)`
with a `Duration` that covers the whole call, including checkout and setup.
For retries, apply `RetryLayer` after the timeout layer so each attempt gets
its own deadline. Without a timeout, a stalled call may wait indefinitely.
Async retries require an executor with a timer. If you disable default
features, enable `executors-tokio` and call `opendal::install_default()`
before constructing the operator, or set a timer-capable executor on its
operation context.

SFTP now buffers each directory and releases the connection before yielding
its first entry. Allow enough I/O time for the entire directory, including
close. Deep walks may hold buffered entries for multiple parent directories.

## Consolidate S3 providers in 0.61

Replace the following standalone schemes, `services-<scheme>` features,
builders, generated configs and registration functions with `s3`,
`services-s3`, `S3`, `S3Config` and `register_s3_service`. Operators now report
`s3`. Update scheme checks, URI allowlists and test environment prefixes.
For example, replace `minio://bucket/path` with
`s3://bucket/path?provider=minio` and keep the explicit endpoint.

| Previous schemes | New settings |
| --- | --- |
| `ceph-rgw`, `garage`, `minio`, `rustfs`, `seaweedfs` | Set `provider` to the previous scheme and keep the endpoint. Garage requires a region. |
| `swift-s3api` | Use `provider=swift` and the gateway endpoint. |
| `b2-s3`, `cos-s3`, `obs-s3`, `oss-s3` | Drop `-s3` from the provider name. For example, use `s3://bucket/prefix?provider=oss&region=cn-hangzhou`. |
| `ionos`, `ovhcloud`, `scaleway`, `wasabi` | Use the previous scheme as `provider` and keep `region`. |
| `exoscale`, `qingstor`, `hetzner`, `spaces` | Use the previous scheme as `provider`. Rename `zone`, `location` or `datacenter` to `region`. Spaces signs derived endpoints in `us-east-1`. For separate signing and location values, set the complete base endpoint and signing region explicitly. |
| `gcs-s3`, `tigris` | Use `provider=custom`, `region=auto` and `https://storage.googleapis.com` or `https://t3.storage.dev` respectively. Enable virtual hosts for Tigris. |
| `neon` | Use `provider=custom` with the branch endpoint and its signing region. |
| `akamai`, `ibm-cos`, `idrive-e2`, `storj`, `tos-s3`, `lakefs-s3` | Use `provider=custom` and keep the endpoint. Set the previous signing region (default `us-east-1`, IBM `us-standard`, TOS requires a region). Enable virtual hosts for Akamai and TOS. Keep the lakeFS branch as the first root segment. Custom endpoints do not validate service-specific fields such as the branch. |

`S3Config::enable_virtual_host_style` now takes `Option<bool>`. Use `None` for
the provider default, `Some(false)` for path style or `Some(true)` for virtual
hosts. The builder accepts `.virtual_host_style(false)` and retains
`.enable_virtual_host_style()`. Preserve any explicit addressing override.

Keep `provider` set for these migrations. Omitting it enables AWS credential,
region and endpoint discovery and changes checksum capabilities. Providers
accept direct keys, environment keys and shared profile keys. Supply both
keys and disable config loading to exclude ambient credentials.

The native `b2`, `cos`, `gcs`, `lakefs`, `obs`, `oss`, `swift` and `tos`
schemes are unchanged. For S3 access to Swift and lakeFS the URI authority
names the bucket. The native URIs identify the endpoint there.

R2, OCI and Supabase retain their own `r2`, `oci` and `supabase` schemes,
builders, configs and registration functions, but their separate `services-r2`,
`services-oci` and `services-supabase` Cargo features are removed. Enable
`services-s3` instead; it always enables and registers `s3`, `r2`, `oci` and
`supabase` together.

## Keep TLS for TOS requests and presigned URLs

Before upgrading to Rust 0.61 or a binding built on it, replace `http://`
with `https://` in native `tos` endpoints to keep TLS. Check builder calls,
configuration maps and the `endpoint` option in `tos://` URIs.

Rust 0.60.x used HTTPS even for `http://` endpoints. Rust 0.61 honors an
explicit `http://` and sends requests in plaintext. Anyone on the network
path can read or modify traffic, including object data and authorization
headers. Newly generated presigned URLs also use HTTP and can expose access
to the signed operation. Endpoints with `https://`, bare hostnames and
automatically generated regional endpoints continue to use HTTPS. This
change does not affect the S3-compatible API.

## Remove `raw::OpList::concurrent`

OpenDAL removes `raw::OpList::concurrent` from `opendal::raw`
(`opendal_core::raw`). It was deprecated in 0.53.2 as a no-op that always
returned `0`. Remove any remaining calls and any branch that requires a nonzero
result, or use `0` if the old constant is needed. Applications that use only
`Operator` need no code changes.

## Build operation options from defaults

In Rust 0.61, all operation options in `opendal::options`, including
`FetchOptions`, are non-exhaustive. Outside `opendal-core`, struct literals no
longer compile, even with `..Default::default()`. Start with the type's default
and assign the public fields you need. Defaults and operation behavior stay the
same. Add `..` to patterns that destructure options.

```diff
-let options = ReadOptions {
-    range: (0..10).into(),
-    ..Default::default()
-};
+let mut options = ReadOptions::default();
+options.range = (0..10).into();
 let data = op.read_options(path, options).await?;
```

You can also use the existing fluent API, for example
`op.read_with(path).range(0..10).await?`.

## Presentation headers on copy

When replacing metadata, you can now set `content_disposition`,
`content_encoding` and `cache_control` on `CopyOptions` or the copy and copier
builders. Set `replace_metadata` to `true` and supply every field you want to
keep. Copy preserves the bytes. Use `stat` to verify the stored headers.

If you deploy the .NET native library separately, upgrade it together with
its managed assembly. The native copy options layout has changed.

## Replace Rust `remove_all` with recursive deletion

Both Rust operators have removed the `remove_all` method deprecated in 0.55.0.
Recursive deletion now respects path boundaries on Memory and services using
simulated recursive deletion. `"a"` deletes the exact entry and the entire
`"a/"` tree, including its directory marker. Use `"a/"` to preserve a coexisting
file `"a"`. Neither spelling deletes `"ab/"`. A recursive delete of `"/"` clears
the contents of the configured root and keeps the root itself. This requires
list support. Simulated recursive deletion buffers matching paths before
deleting them, so memory usage grows with their total length. Without list
support, clearing the root returns `Unsupported`. It also rejects conditions
and version selectors with `Unsupported`. To target a particular file version
or check a condition, delete the named file directly.

Native recursive delete implementations must preserve the configured root or
reject `/` with `Unsupported`. With `azdls`, an unconditional recursive delete
of `/` without a version selector clears a configured directory in place. It
buffers all direct child paths before deleting them. If the configured root is
the root of the Azure file system, `azdls` returns `Unsupported`.

The `dropbox` and `hf3fs` services reject root deletion. On these services,
delete named children individually.

On `opfs`, recursively deleting `/` clears the contents of the origin root or
configured subdirectory and preserves the root directory itself. Non-recursive
deletion of a configured subdirectory root returns `Unsupported`.

When `gdrive` uses a folder as its configured root, recursively deleting `/`
moves the folder's children to the trash and keeps the folder. Clearing the
root of My Drive or a shared drive returns `Unsupported`.

For `opendal::Operator`, enable recursion on `delete_with`.

```diff
-op.remove_all("a/").await?;
+op.delete_with("a/").recursive(true).await?;
```

For `opendal::blocking::Operator`, pass `DeleteOptions` to `delete_options`.

```diff
-op.remove_all("a/")?;
+let mut options = opendal::options::DeleteOptions::default();
+options.recursive = true;
+op.delete_options("a/", options)?;
```

For literal prefix cleanup, finish listing before deleting anything so that
removing objects cannot shift later pages. Delete files first, then remove
directory markers deepest first. Wait for each directory delete before
removing its parent. The example buffers all matching paths.

```rust
# use opendal_core::{Operator, Result};
# async fn example(op: Operator) -> Result<()> {
use std::cmp::Reverse;
let prefix = "events/2026-12-";
let mut lister = op.lister_with(prefix).recursive(true).await?;
let mut paths = Vec::new();
while let Some(entry) = lister.next().await? {
    paths.push(entry.path().to_owned());
}
let (mut dirs, files): (Vec<_>, Vec<_>) = paths.into_iter()
    .partition(|path| path.ends_with('/'));
op.delete_iter(files).await?;
dirs.sort_unstable_by_key(|path| Reverse(path.matches('/').count()));
for dir in dirs {
    if dir != "/" {
        op.delete(&dir).await?;
    }
}
# Ok(())
# }
```

Passing an `Entry` directly forwards its metadata version (`meta.version()`) to
`IntoDeleteInput`. On versioned stores this can permanently delete a specific
version. Pass path strings to request ordinary deletes of current objects.
With the `futures` feature, `delete_try_stream` also accepts a fallible stream
of file paths from a stable snapshot. Finish that operation before deleting
any directories.

## Directory creation accepts either spelling

`create_dir("a/b")` now creates `"a/b/"` just like `create_dir("a/b/")`.
Callers that relied on `NotADirectory` to validate a trailing slash must check
their input explicitly. Directory entries still end in `/`.

## Python operator pickling and copying

Python 0.49.0 preserves layers added with `.layer()` when copying or
pickling operators. Upgrade workers first and stop reapplying layers to
new payloads. See the [Python migration guide](https://github.com/apache/opendal/blob/main/bindings/python/upgrade.md#pickling-and-copying-layered-operators-in-0490).

## Conditional append on Azure Data Lake Storage Gen2

In Rust 0.61, Azdls returns `ConditionNotMatch` when an append with
`if_not_exists(true)` or `if_none_match("*")` targets an existing file, even
when it contains data. Use an unconditional append only if appending to an
existing file is intended.

Azdls rejects append with a concrete ETag in `if_none_match` with
`Unsupported` before sending a request. Use `if_not_exists(true)` to create a
new file. If you need to append to a specific revision, coordinate writers
externally. The create-only condition protects creation alone. A later
failure can leave an empty file or earlier chunks, and another writer can
replace the file between creation and append.

## Remove no-op S3 and OSS config options

The S3 and OSS builders no longer accept `enable_versioning`,
`batch_max_operations`, `delete_max_size`, `disable_stat_with_override`,
`disable_write_with_if_match` and `enable_write_with_append` (S3), or
`enable_versioning`, `batch_max_operations` and `delete_max_size` (OSS).
None of these fields changed behavior. Remove typed field references and
builder calls in Rust, the removed builder calls in Java, the removed
`TypedDict` keys in Python, and the removed init properties in .NET:

```diff
-opendal::services::S3::default().enable_versioning(true)
+opendal::services::S3::default()
```

Config maps and URIs that still carry the old keys remain accepted and
ignored, with unchanged runtime capabilities. Java callers drop builder
calls on `ServiceConfig.S3` and `ServiceConfig.Oss` (their constructors
are private, so there are no positional constructor arguments to update).

## Unused raw types removed

`opendal::raw` no longer exports `RpDelete`, `RpList`, `RpWrite`, `RpCopy`,
`ThreeWays`, or `FourWays`. Replace the enums with a local enum or nested
`TwoWays`.

- Remove `Operation::Info` match arms. `Operation` no longer implements
  `Default`. Choose the operation explicitly.
- Replace `build_abs_path`, `build_rooted_abs_path`, and `build_rel_path` with
  `build_absolute_path`, `build_rooted_absolute_path`, and `build_relative_path`.
- Use `jiff::SignedDuration` and `std::time::Duration::try_from` in place of
  `raw::SignedDuration` and `signed_duration_to_duration`. For strings, use
  `signed_to_duration`.
- Use `parse_header_to_str(headers, CACHE_CONTROL)` in place of `parse_cache_control`.
- Replace `RelatedPart::from_request` with `RelatedPart::new()`, `header`, and
  `content`. Build HTTP responses directly instead of calling `RelatedPart::into_response`.
- `BytesContentRange` no longer implements Serde's `Serialize` or `Deserialize`.
  Use `to_header()?` and `parse::<BytesContentRange>()?` for HTTP header values.

## Handle errors from `raw::BytesContentRange::to_header`

`to_header()` now returns `opendal::Result<String>`. Invalid outgoing ranges
return `ErrorKind::ConfigInvalid` and display as empty text. Propagate the
error before setting the header in functions that return `opendal::Result`.

```diff
-request = request.header("Content-Range", range.to_header());
+request = request.header("Content-Range", range.to_header()?);
```

## Check generic bounds on `raw::oio::PrefixLister`

If your generic code requires `PrefixLister<L>: Sync`, add an `L: Sync` bound.
Code that already requires `L: oio::List` needs no changes because `oio::List`
requires `Sync`.

## Metrics interceptors are private

Rust 0.61.0 removes five exports hidden from rustdoc. Remove imports of
`MetricsInterceptor`, `FastmetricsInterceptor`, `OtelMetricsInterceptor`,
`PrometheusInterceptor`, and `PrometheusClientInterceptor`. If you constructed
`MetricsInterceptor` directly, attach `opendal_layer_metrics::MetricsLayer::new()`
to your operator with `.layer()` instead.

## HTTP metrics include `http_method`

The `metrics`, `prometheus`, `prometheus-client`, `fastmetrics`, and
`otelmetrics` layers add an `http_method` label to all nine HTTP metrics. The label
holds the request method, such as `GET` or `PROPFIND`. The
[`opendal-layer-observe-metrics-common`](https://docs.rs/opendal-layer-observe-metrics-common)
docs list the reported methods. Each other method reports as `_OTHER`.
Operation metrics keep their labels. Update metrics consumers and dashboards
that assume the previous HTTP metric label set.

Before you upgrade, remove or rename each registry-wide constant label named
`http_method`. With such a label, `prometheus` and `prometheus-client` export
`http_method` twice in each HTTP sample, and `FastmetricsLayer` registration
returns an error.

`opendal_layer_observe_metrics_common::MetricLabels` has a new public field,
`http_method: Option<&'static str>`. Storage operations set it to `None`.
A struct literal or pattern that names every field and has no
`..` no longer compiles. In a literal, add `http_method: None` or end it with
`..Default::default()`. In a pattern, add `http_method` or end it with `..`.

## Build service configs from `Default`

`AzblobConfig`, `AzdlsConfig`, `AzfileConfig`, `CacacheConfig`,
`CloudflareKvConfig`, `CompfsConfig`, `CosConfig`, and `DbfsConfig` are now
`#[non_exhaustive]`, like the other service configs. So is
`opendal_service_azure_common::AzureStorageConfig`. Struct literals outside the
defining crate no longer compile, even with `..Default::default()`. Start from
the default value and set the fields. End patterns with `..`.

```diff
-let config = CosConfig {
-    bucket: Some("bucket".to_string()),
-    ..Default::default()
-};
+let mut config = CosConfig::default();
+config.bucket = Some("bucket".to_string());
```

## Use `BufferCursor` to seek within a `Buffer`

In Rust 0.61, `Buffer` no longer implements `std::io::Seek`. Reading consumes
bytes, so `Buffer` could report the wrong position and could not rewind.
Sequential reads need no changes. For random access, wrap the buffer in
`opendal::BufferCursor` before the first read. Position zero refers to the start
of the remaining data. The cursor cannot recover bytes already consumed.

```rust
use opendal::{Buffer, BufferCursor};
use std::io::{Read, Seek, SeekFrom};

let buffer = Buffer::from("abcdef");
let mut cursor = BufferCursor::new(buffer);
let mut bytes = [0; 2];
cursor.read_exact(&mut bytes)?;
assert_eq!(cursor.stream_position()?, 2);
assert_eq!(cursor.seek(SeekFrom::Start(7))?, 7);
assert_eq!(cursor.read(&mut bytes)?, 0);
cursor.rewind()?;
cursor.read_exact(&mut bytes)?;
assert_eq!(&bytes, b"ab");
# Ok::<(), std::io::Error>(())
```

`Buffer::seek` rejected positions past EOF. `BufferCursor` accepts them and
reads return `Ok(0)` until you seek back into the data. If you need an upper
bound, save `buffer.len()` before wrapping the buffer and check the target.

## Set the merge gap on each multi-range fetch

Remove `gap` from `ReadOptions` and `ReaderOptions`. It had no effect on
single-range reads, streams, or presigned requests. Remove calls to
`FutureReader::gap` and `raw::OpReader::{with_gap, gap}`. Pass the threshold to
`Reader::fetch_with` or `Reader::fetch_options` instead.

```diff
-let reader = op.reader_with(path).gap(0).await?;
-let buffers = reader.fetch(ranges).await?;
+let reader = op.reader(path).await?;
+let buffers = reader.fetch_with(ranges).gap(0).await?;
```

Alternatively, set `gap` to `0` on `options::FetchOptions::default()` and pass
the options to `reader.fetch_options(ranges, options).await?`.
Zero merges only overlapping or adjacent ranges. Plain `reader.fetch(ranges)`
still merges gaps of up to 1 MiB.

## C ABI 3 and the Go loader

Remove calls to `opendal_read_options_set_gap` and `opendal_reader_options_set_gap`.
Rebuild native callers with the matching ABI 3 header and library. The Go
binding in this checkout requires ABI 3. Go v0.2.0 and its bundled v0.60.0
library remain on ABI 2. See the [C migration guide](https://github.com/apache/opendal/blob/main/bindings/c/upgrade.md#c-abi-3).

## Zig operation options

Pass a Zig value as the final argument to operations that take options,
including `Deleter.delete`. Use `.{}` for defaults. `Operator.init` still takes
C service options.

```diff
-var data = try op.read(path);
+var data = try op.read(path, .{});
-try op.renameWith(src, dest, opts);
+try op.rename(src, dest, .{ .if_not_exists = true });
```

`write` returns void. For the owned metadata from the write itself, call
`op.writeWithMetadata(path, data, .{})` or `writer.closeWithMetadata()` and
release the result with `deinit()`.

## Replace removed Rust raw helpers and features in 0.61

OpenDAL 0.61 removes `new_xml_serialize_error`, `new_xml_deserialize_error`
and `new_task_join_error` from `opendal_core::raw` and `opendal::raw`.
Map errors where you call the XML library or join a Tokio task. For example,
replace `.map_err(raw::new_xml_deserialize_error)` with
`.map_err(|e| Error::new(ErrorKind::Unexpected, "deserialize xml").set_source(e))`.
Use `"serialize xml"` for serialization and `"tokio task join failed"` for
task joins to preserve the previous error messages.

Both crates also remove the `raw::Instant` and `raw::SystemTime` re-exports.
Import these types from `std::time` on native targets. For browser clocks on
`wasm32-unknown-unknown`, depend on `web-time` and import them from `web_time`.

Remove `internal-tokio-rt` from the features you request on `opendal-core`
or `opendal`. For the blocking API, enable `blocking` on `opendal` or add
`opendal-blocking` if you use `opendal-core` directly. If your code uses
the Tokio runtime directly, add `tokio` with the runtime features you need.

## S3 custom endpoints in path-style mode

`services::S3` no longer strips a leading `<bucket>.` label from non-AWS custom
endpoint hostnames when using the default path-style addressing (`build_endpoint`
and the fallback `HEAD` request in `S3::detect_region`). Host, port, and base
path are preserved as configured so endpoints whose leading DNS label matches
the bucket name (for example `https://probe.store.test:9100` with bucket
`probe`) are addressed as given.

Users who previously passed a bucket-prefixed non-AWS custom endpoint in
path-style mode and relied on prefix stripping should set `endpoint` directly to
the parent host (for example `https://store.test:9100`). Virtual-hosted-style
mode, standard AWS S3 endpoint normalization, and region detection for AWS, R2,
OSS, and Neon are unchanged.

## Native TiKV service removal

OpenDAL removes the `services-tikv` feature, the `opendal-service-tikv` crate,
and the `Tikv` builder and `TikvConfig` in `opendal::services`. The default
registry returns `ErrorKind::Unsupported` for the `tikv` scheme.

Use a TiKV RawKV client to access existing data. Configure the same PD
endpoints and TLS settings. OpenDAL used the normalized path without a
leading slash as the key. For example, the path `dir/file` maps to the
RawKV key `dir/file`. Read a known key to verify the mapping before writing.
To defer migration, pin a release that includes the service.

## Native monoiofs service removal

OpenDAL removes the `services-monoiofs` feature, the `opendal-service-monoiofs`
crate, and `opendal::services::{Monoiofs, MonoiofsConfig}`. The default
registry returns `ErrorKind::Unsupported` for the `monoiofs` scheme.

For ordinary local file I/O, enable `services-fs` and use `opendal::services::Fs`
or the `fs` scheme with the same root. The `fs` service does not reproduce
the `monoio` runtime’s I/O behavior. If you rely on that behavior, use
`monoio` directly or pin an earlier release that includes `monoiofs`.

## Native IPFS and IPMFS service removal

OpenDAL removes the `ipfs` gateway reader and the `ipmfs` service for Kubo's
mutable file system (MFS). Remove the `services-ipfs` and `services-ipmfs` Cargo
features and dependencies on `opendal-service-ipfs` and `opendal-service-ipmfs`.
`opendal::services` no longer exports `Ipfs`, `Ipmfs`, their configuration types,
scheme constants, or registration functions. With the default registry,
`Operator::via_iter` and `Operator::from_uri` return `ErrorKind::Unsupported`
for either scheme. Bindings that included these services also reject those schemes.

For reads by content ID, use an IPFS gateway client and verify how it handles
paths, directory listings, and byte ranges. For mutable paths, use a client
that supports Kubo's MFS API. An HTTP gateway URL alone cannot replace MFS
operations. To defer migration, pin a previous release that includes the
service. Python users who store integer scheme values should first follow the
[Python upgrade guide](https://github.com/apache/opendal/blob/main/bindings/python/upgrade.md#native-ipfs-and-ipmfs-service-removal).

## Removed `docs::rfcs` module

OpenDAL removes the doc-only `opendal::docs::rfcs` (`opendal_core::docs::rfcs`)
module and the in-repo `core/core/src/docs/rfcs/` archive so the repository
carries only living documentation (`DESIGN.md`, [`crate::docs::specs`], and API
documentation). Historical RFCs remain available on their original GitHub pull
requests and in git history; new design proposals live in
[GitHub Discussions (Proposals)](https://github.com/apache/opendal/discussions/categories/proposals).

## HDFS Native uses hdfs-native 0.16

`services-hdfs-native` uses `hdfs-native` 0.16. These changes affect existing
users:

- The client applies its umask to new files and directories, including the
  parent directories that `rename` creates. With the default umask `022`,
  directories get mode `0755` instead of `0777`, and files keep `0644`. With
  another umask, file modes change too: umask `002` gives `0664` files. To keep
  `0777` directories, set `fs.permissions.umask-mode` to `000`. Files then get
  `0666`.
- New files take `dfs.blocksize` and `dfs.replication` from the client's Hadoop
  configuration. To keep the NameNode's defaults, remove these keys from
  `options` and from the client's configuration files.
- Building the service fails with `ConfigInvalid` when the umask, block size or
  replication value cannot be parsed.
- For a service without `kerberos_*` settings, a token for the NameNode in
  `HADOOP_TOKEN_FILE_LOCATION` now takes precedence over the Kerberos ticket
  cache, and over `user` with simple authentication. The NameNode then treats
  the token's owner as the caller.
- When `dfs.namenode.kerberos.principal` is set, the NameNode must have that
  principal. Correct a wrong value, or remove it. With `_HOST` and a NameNode IP
  address that has no reverse DNS name, set the exact principal.
- With `kerberos` authentication, the client no longer falls back to simple
  authentication. Set `ipc.client.fallback-to-simple-auth-allowed` to `true` to
  allow it.
- The client enforces `hadoop.rpc.protection`. Include the level that the
  NameNode requires, or remove the property. With simple authentication, the
  list must include `authentication`.
- An `AccessControlException` that ends the NameNode connection, for example
  when the NameNode rejects simple authentication, now fails with
  `PermissionDenied` instead of `Unexpected`.

The
[`HdfsNative` documentation](https://docs.rs/opendal-service-hdfs-native/latest/opendal_service_hdfs_native/struct.HdfsNative.html)
describes these rules.

## Use Jiff timestamps directly

Rust 0.61 replaces `opendal::raw::Timestamp` with `opendal::Timestamp`, a
re-export of `jiff::Timestamp` from Jiff 1. Import it from `opendal` or
`opendal_core` and remove `.into_inner()`. Metadata and time conditions,
including presigned operations, use the same type. The path to
`opendal::raw::PresignedRequest` stays unchanged.

Parsing and constructors return `jiff::Error`. Service implementations can
use `raw::parse_timestamp(s)` for ISO 8601 responses and
`.map_err(raw::new_timestamp_error)?` for out-of-range timestamps.
Use `std::time::SystemTime::try_from(timestamp)` instead of `.into()`
because the platform may have a narrower range. On `wasm32-unknown-unknown`,
use `web_time::web::SystemTimeExt` to convert between `web_time::SystemTime`
and `std::time::SystemTime` only for times at or after the Unix epoch.

For protocol dates, replace `timestamp.format_http_date()` with
`opendal::raw::format_http_date(timestamp)` and `Timestamp::parse_rfc2822(s)`
with `opendal::raw::parse_rfc2822(s)`. HTTP dates still use whole seconds in GMT.

# Upgrade to v0.60

This guide covers the upgrade from OpenDAL core 0.59.5 to 0.60.0. Bindings and
integrations have their own package versions.

## Capability accessors and storage hints

Replace capability field reads such as `cap.read` with `cap.read()`. Replace
`op.info().capability().shared` with `op.info().hints().shared()`. The same
hints also report directory stat and file and directory coexistence.
`presign()` reports whether any of the four operation-specific presign
capabilities is set.

Capability limits return `Option<u64>` in place of `Option<usize>`. Keep
limits as `u64` for comparisons and check the range before converting one
for a buffer allocation. Use `None` to clear a limit. `Some(0)` also clears
it. In OpenDAL 0.60.0, Rust's `Capability` uses a private `u128` and six
`u64` slots. `Hints` uses a private `u8`. The types occupy 64 bytes and one
byte, respectively, on 32-bit and 64-bit targets.

Service authors construct capabilities with `Capability::new().with_read(true)`
and declare storage properties in `Service::hints()`. Layer wrappers implement
`hints()` and forward their inner hints for properties they preserve. Use the
`without_*` methods to clear an operation's capabilities and associated limits.

Pass presentation headers on write and compose, response overrides on stat
and read, checksum metadata hints, and listing page size hints directly.
Any reported presentation metadata follows the service's header policy. For
example, RSilo stat can return its default `Cache-Control: no-cache` after a
write with a different requested value. See the
[metadata specification][crate::docs::specs::metadata#presentation-headers].

Check `write_with_user_metadata()` and `compose_with_user_metadata()` before
supplying a user metadata map, including an explicitly empty one.

Remove `CapabilityCheckLayer` and the `layers-capability-check` feature from
applications that used them. Core validates strict options at the operation
entry points. If your application required a best-effort option to take
effect, verify that behavior on the storage endpoint you use.

`CapabilityOverrideLayer::from_overrides` accepts capability and hint names.
Remove overrides for the deleted best-effort flags. Use `presign=false` to
clear the presign capabilities or set the individual `presign_*` entries to
enable them. Programmatic overrides can set storage hints with `with_hints`.

## Replacing metadata on copy

To replace metadata during a copy, check `copy_with_replace_metadata()` and
set `CopyOptions::replace_metadata` or call `.replace_metadata(true)` on the
copy or copier builder. Leave all metadata options unset to clear the copied
metadata. Supplying any metadata option without this opt-in returns
`ConfigInvalid`. A supplied user metadata map still requires
`copy_with_user_metadata()`, even if the map is empty. Use
`..Default::default()` for the new fields in existing `CopyOptions` literals
that perform ordinary copies.

Callers following the earlier 0.60 development API should replace checks for
`copy_with_content_type()` and `copy_with_content_language()` with the
replacement capability check. Content-Type and Content-Language are best
effort. Call `stat` on the copied destination to verify any presentation
values the application needs. For the portable contract, see the
[metadata specification][crate::docs::specs::metadata#replacing-metadata-on-copy].

## Suffix reads and presigned operations

For a nonempty suffix read without a content length hint, check
`read_with_suffix()` on the configured operator. When OpenDAL simulates the
range, it needs `stat` to obtain the length, and `stat_with_version` if the
read specifies a version. To avoid the lookup, supply the full length of
the object being read as the content length hint or use a forward byte range.

Check the matching `presign_*` capability before presigning. Presigned
suffix reads require native support. Use an ordinary write for append or
object expiration and an ordinary delete for recursive deletion.

## C ABI 2 and Go v0.2.0

When upgrading the C binding from v0.47.8 to v0.48.0, rebuild native callers
with the matching ABI 2 header and library. The capability getter writes a
72-byte snapshot into a caller-provided buffer. The snapshot carries two
64-bit flag words and six 64-bit limits. Query storage hints through the
separate hints getter. See the
[C ABI migration guide](https://github.com/apache/opendal/blob/main/bindings/c/upgrade.md#opendal_capability-abi-change)
for the buffer and limit rules.

When upgrading the Go binding from v0.1.16 to v0.2.0, use
`GetCapability()` in place of `GetFullCapability()` for the effective
capabilities and use `GetHints().Shared()` to check shared storage.
`GetNativeCapability()` is removed. If you supply your own native library,
rebuild it with ABI 2 from the matching source. See the
[Go upgrade guide](https://github.com/apache/opendal/blob/main/bindings/go/upgrade.md#opendal_capability-layout)
for the loader and API changes.

## Storage hints in other bindings

Use your binding's hints API to check shared storage, directory stat, and
file and directory coexistence. The binding guides describe the capability
accessors and limit types.

| Binding | Hints access | Upgrade guide |
| --- | --- | --- |
| C++ | `op.GetHints()` | [C++](https://github.com/apache/opendal/blob/main/bindings/cpp/upgrade.md#capabilities-and-storage-hints) |
| Java | `operator.info.hints` | [Java](https://github.com/apache/opendal/blob/main/bindings/java/upgrade.md#capabilities-storage-hints-and-best-effort-options) |
| Node.js | `op.hints()` | [Node.js](https://github.com/apache/opendal/blob/main/bindings/nodejs/upgrade.md#capabilities-and-storage-hints) |
| Python | `op.hints()` | [Python](https://github.com/apache/opendal/blob/main/bindings/python/upgrade.md#capabilities-and-storage-hints) |
| Ruby | `op.hints` | [Ruby](https://github.com/apache/opendal/blob/main/bindings/ruby/upgrade.md#capabilities-and-storage-hints) |
| .NET | `op.Info.Hints` | [.NET](https://github.com/apache/opendal/blob/main/bindings/dotnet/upgrade.md#capabilities-and-storage-hints) |
| OCaml | `Operator.OperatorInfo.hints (Operator.info op)` | [OCaml](https://github.com/apache/opendal/blob/main/bindings/ocaml/upgrade.md#capabilities-and-storage-hints) |

## Rust storage integrations

Upgrade the OpenDAL dependency alongside an integration that accepts its
public types. When upgrading the `object_store_opendal`, `dav-server-opendalfs`,
`parquet_opendal`, or `unftp-sbe-opendal` integration built on OpenDAL 0.60,
use `opendal` or `opendal-core` 0.60 for the types you pass to it.

The generic `ObjectStoreBuilder` advertises empty file writes. Directory
creation returns `Unsupported`, including for the root, because an injected
`ObjectStore` can map `report/` and `report` to the same key. With directory
stat simulation enabled, a prefix with children can still stat as a directory.
The generic builder leaves file and directory coexistence and write user
metadata support unset. When your injected store supports them, use
`CapabilityOverrideLayer::with_hints` to declare coexistence or override
`write_with_user_metadata` to enable explicit user metadata.

## Native Alluxio service removal

OpenDAL removes the native Alluxio REST service, including the
`services-alluxio` Cargo feature, the Rust builder `opendal::services::Alluxio`
and `AlluxioConfig`, and the `opendal-service-alluxio` crate. The built-in
registry no longer resolves the `alluxio` scheme. In Rust, `Operator::via_iter`
and `Operator::from_uri` now return `ErrorKind::Unsupported` for that scheme.
Java, Python, Node.js, and .NET also drop support for the scheme. Java, Python,
and .NET remove their typed Alluxio configuration APIs.

To keep using the Alluxio REST API, pin to an earlier OpenDAL release that
includes the service (such as `opendal` 0.59.5 for Rust) or use a client that
supports your Alluxio deployment. If your application can access the
underlying storage directly through a supported OpenDAL service, configure
that service with its own endpoint, credentials, and root. Verify that the
paths resolve to the intended data and that the service supports the
operations your application needs before switching.

Python applications that compare `Scheme` members to integers or store their
integer values need to migrate before upgrading. See the [Python upgrade guide](https://github.com/apache/opendal/blob/main/bindings/python/upgrade.md#native-alluxio-service-removal).

## Deprecation of `FoyerLayer`

`FoyerLayer` (`layers-foyer`) is deprecated in favor of `CacheLayer` (`layers-cache`) backed by `services::Foyer` (`services-foyer`):

```rust,ignore
use opendal::{layers::CacheLayer, services, Operator, Result};

let cache = Operator::new(services::Foyer::new().cache(hybrid_cache))?;
let op = source.layer(CacheLayer::new(cache)?);
```

Foyer reports `shared()` as false for operators built with independent default
caches. To share resident entries across operators with the same root, pass
clones of the same live `HybridCache` to their builders. Foyer allows a file
and a child key to coexist and reports `dir_stat()` as false in both modes.

## Deprecation of `OperatorFactory`

OpenDAL 0.60.0 deprecates the `OperatorFactory` type alias in both `opendal`
and `opendal-core`. Replace `opendal::OperatorFactory` or
`opendal_core::OperatorFactory` with `fn(&OperatorUri) -> Result<Operator>`
and import `OperatorUri`, `Result`, and `Operator` from the same crate.

## Minimum supported Rust version

OpenDAL now requires Rust 1.95 or later (up from 1.91).

## `MetricsLayer` recorder compatibility

`MetricsLayer` now uses `metrics` 0.25. Cargo resolves `metrics` 0.24 and
0.25 as separate crates with separate global recorders.

If your application enables `layers-metrics` or uses `opendal-layer-metrics`
directly, update any direct `metrics` dependency to `0.25` and use a recorder
or exporter built with `metrics` 0.25. For Prometheus, upgrade to
`metrics-exporter-prometheus` 0.19. Use `PrometheusBuilder::new().install_recorder()`
when your application renders the metrics itself.

## `ThrottleLayer` read admission

`ThrottleLayer` acquires quota before dispatching each exact range request
from a chunked read or `Reader::fetch`. An exact request larger than `burst`
fails with a permanent `ErrorKind::RateLimited` error.

For chunked reads, set `chunk` to at most `burst` bytes or increase `burst`.
`Reader::fetch` can merge several ranges, including the gaps between them,
into a single exact request. Set `chunk` on `Operator::reader_with` to split
merged ranges into requests that fit in the burst.

For sequential reads, omit `chunk` on `Operator::read_with` or use
`Reader::read` on an unchunked reader. Full and single-range streaming reads
acquire quota as they deliver bytes and can deliver more than one burst over
time. The underlying request can start before delivery quota is available.

## Path normalization

Operation paths preserve leading and trailing whitespace, including paths made
entirely of whitespace. If your application previously relied on OpenDAL to
trim user input, call `trim()` before passing the input to OpenDAL.

Operation paths and service roots remove components equal to `.`. For example,
`./data/./file` addresses `data/file`. Operation paths still use a trailing `/`
to mark directories.

## Tokio runtime for blocking presign methods

The four Rust methods `blocking::Operator::presign_stat`, `presign_read`,
`presign_write`, and `presign_delete` now spawn tasks on the captured Tokio
runtime, like their `_options` variants. The runtime must stay alive and
advance those tasks while the caller waits.

If your code uses an idle current-thread runtime, create the blocking
operator with a multi-thread Tokio runtime. To keep using a current-thread
runtime, drive it with `Runtime::block_on` on a separate thread during the
blocking call. In async code, use the async `Operator` presign methods.

## Write checksum intents

Check `Capability::write_with_checksum` to discover native write checksum
support. It replaces the four unreleased per-algorithm checksum flags. A service
with this capability accepts `WriteChecksum::Any` on non-append writes and
checks support for a requested algorithm before starting I/O.

Existing `.write_with(...).checksum(checksum)` and
`.writer_with(...).checksum(checksum)` calls continue to accept a `Checksum`.
Convert a checksum with `.into()` when assigning it directly to
`WriteOptions::checksum`, and match `WriteChecksum::Expected` when reading a
caller-supplied digest from `OpWrite::checksum()`. `Metadata::checksum()` still
returns a verified full-file `Checksum` when available.

## Per-write expiration

`WriteOptions` now has an `expires` field. Use `expires: None` or
`..Default::default()` to preserve the previous behavior. Check support through
`Capability::write_with_expires()`.

## `ReadOptions` gains `limit`

Use `..Default::default()` in `ReadOptions` struct literals, or set
`limit: None` to keep requiring the complete length of a bounded range.
Set `limit: Some(n)` to read up to the first `n` bytes of the selected range
and accept EOF after a valid starting byte.

## Read and stat checksum hints

`ReadOptions`, `ReaderOptions`, and `StatOptions` now have a `checksum` field
that defaults to `false`. In exhaustive struct literals, set `checksum: false`
or use `..Default::default()` to preserve the previous behavior. In exhaustive
patterns, include `checksum` or ignore the new field with `..`.

## Checksum layer configuration

Development snapshots configured `ChecksumLayer` with `write(policy)` or
`with_write(policy)`. Remove the `WriteChecksumPolicy` import from the crate
root (`opendal` or `opendal_core`) or the layer (`opendal::layers` or
`opendal_layer_checksum`), and choose the method for your previous argument.

| Previous `write` or `with_write` argument | Current method |
| --- | --- |
| `WriteChecksumPolicy::Fast` | `with_write_fast()` (the default) |
| `WriteChecksumPolicy::Any` | `with_write_any()` |
| `WriteChecksumPolicy::Algo(algo)` | `with_write_algo(algo)` |
| `None` | `without_write()` |

Use the matching `WriteChecksum` variant directly where a per-write request
previously accepted a `WriteChecksumPolicy`. A caller-supplied digest still
applies to an individual write through `WriteChecksum::Expected`.

For older snapshots, replace `require_write(required)`, `verify_read(enabled)`,
and `require_read(required)` with `with_require_write(required)`,
`with_verify_read(enabled)`, and `with_require_read(required)`.

For example, require a supported checksum on whole-object reads and disable
write checksum injection.

```rust,ignore
use opendal::Operator;
use opendal::layers::ChecksumLayer;

fn require_read_checksums(op: Operator) -> Operator {
    op.layer(ChecksumLayer::new().without_write().with_require_read(true))
}
```

Enable the `layers-checksum` feature to import `ChecksumLayer` and
`register_checksum_layer` from `opendal::layers`. With a direct layer dependency,
import them from `opendal_layer_checksum`. Call `register_checksum_layer` with
`OperatorRegistry::get()` to register only this layer manually.

## Automatic capability simulation

The `auto-simulate` feature in `opendal` and `opendal-core` controls whether
`Operator::new` installs `SimulateLayer` automatically. Both crates currently
enable the feature by default. A future release will remove `auto-simulate`
from the default feature set.

If you rely on automatic simulation, add `"auto-simulate"` to your dependency's
`features` list now, even if you use default features.

To opt out of automatic simulation today, set `default-features = false` and
ensure that no dependency enables `auto-simulate`. To apply simulation to
individual operators, see the `SimulateLayer` examples.

## Directory operations

Remove calls to `SimulateLayer::with_create_dir`. Check
[`Capability::create_dir`][crate::Capability::create_dir] before creating
directories. Services without this capability return `Unsupported` for
`create_dir`, including for `/`. Marker-based implementations such as Memory
treat `create_dir("/")` as a successful no-op.

Check [`Hints::dir_stat`][crate::Hints::dir_stat] for directory stat support.
Services can resolve directory paths directly. With directory stat simulation
enabled, `SimulateLayer` resolves unconditional, unversioned stat on a non-root
directory by asking for a listing page of one entry. This requires stat and
list support and an inner directory stat hint of false. Conditional and
versioned stat on non-root directories goes to the inner stack.

The remoteStorage service supports empty document writes and resolves folders
through native stat. With RSilo, a folder reports `NotFound` after its last
document is removed. To establish a folder, write a child document.
`create_dir` returns `Unsupported` for both the root and other paths.

## WebDAV recursive listing

WebDAV now sends `Depth: infinity` for recursive listings by default. The
reported nginx and ownCloud configurations reject that depth with HTTP 403
and 412, respectively. Jianguoyun has been reported to return only one level.

Set `disable_depth_infinity = true` in the affected endpoint's WebDAV
configuration. The default `auto-simulate` feature installs `SimulateLayer`,
which walks the directory tree with `Depth: 1` `PROPFIND` requests for
recursive listing. If `auto-simulate` is disabled, add
`SimulateLayer::default()` to the Rust operator to enable the walk. Collection
deletion still uses one native `DELETE` request.

## Glob listing

`ListOptions` now has a `glob` field. In exhaustive struct literals, add
`glob: None` or use `..Default::default()`. Check support through
`Capability::list_with_glob()`.

For services without native `list_with_glob`, client-side glob simulation is
provided by `SimulateLayer` (controlled by
`SimulateLayer::with_list_glob` and installed automatically when the default
`auto-simulate` feature is enabled).

## Timeout, retry, and AIMD layers

Remove explicit imports of `TimeoutService` and `TimeoutWrapper` from
`opendal::layers` or `opendal_layer_timeout`. Attach the public `TimeoutLayer`
with `Operator::layer`. When composing raw layers directly, use
`raw::Servicer` for the value returned by `raw::Layer::apply_service`.

`TimeoutLayer::with_operation_timeout` takes `opendal::layers::TimeoutOperation`.
Replace `raw::Operation` variants with their `TimeoutOperation` equivalents,
for example `TimeoutOperation::Write` or `TimeoutOperation::Compose`. Remove
any overrides for `raw::Operation::Info` since retrieving operator info is
synchronous and has no deadline.

```rust,ignore
use std::time::Duration;

use opendal::Operator;
use opendal::layers::{TimeoutLayer, TimeoutOperation};

fn with_read_timeout(op: Operator) -> Operator {
    op.layer(TimeoutLayer::new().with_operation_timeout(
        TimeoutOperation::Read,
        Duration::from_secs(5),
    ))
}
```

Use `opendal::layers::RetryOperation` in `RetryBudget::deposit`,
`try_reserve`, and `release` and when matching `RetryEvent::op`. The variant
names are the same for operations that `RetryLayer` handles. Include a
wildcard arm when matching either non-exhaustive enum. If you use split
crates, import these types from `opendal_layer_timeout` and
`opendal_layer_retry`, respectively.

`RetryLayer` uses the operation executor's `Execute::sleep` for async backoff.
If your application relied on the implicit Tokio or browser timer, configure a
base `OperationContext` with a timer-capable executor. For Tokio, use the
[Tokio adapter](#use-standalone-http-transport-and-executor-adapters) with the
runtime's time driver enabled. For a browser runtime, supply an executor whose
`Execute::sleep` uses the host's timers.
If an async retry needs to wait and the executor supplies no timer, it returns
`ErrorKind::ConfigInvalid` with the triggering error as its source. Synchronous
factory retries still use blocking waits.

`HedgeLayer`, `TimeoutLayer`, and `TailCutLayer` still fall back to Tokio when their
executor supplies no timer for a wait.

Previously, when no `AimdLayerBuilder::with_sleep` hook was configured and
the context executor supplied no timer, AIMD fell back to Tokio's timer. AIMD
now uses the context executor for timed admission waits. Remove any calls to
`with_sleep`. If you used the hook or relied on the Tokio fallback, configure
a timer-capable executor in the operator's base `OperationContext`. If your
operator uses the process-wide default, you can instead install a timer-capable
executor with `Executor::install_default`. The first installation wins.

For a Tokio application, add `opendal-executor-tokio` and use `TokioExecutor`
inside a Tokio runtime with time enabled. Pass your existing base context to
retain its transport.

```rust,ignore
use opendal::{Executor, OperationContext, Operator};
use opendal_executor_tokio::TokioExecutor;

fn configure_aimd_executor(op: Operator, context: OperationContext) -> Operator {
    op.with_context(context.with_executor(Executor::with(TokioExecutor::default())))
}
```

A custom executor provides timers through `Execute::sleep`. A paced request
needs a timer only if it reaches the head of its FIFO queue and still has to
wait for a token or for the cooldown to end. If the executor supplies no timer
in that case, AIMD returns a non-temporary `ErrorKind::ConfigInvalid` before
consuming a token or dispatching the request. Requests that can proceed as
soon as they reach the head, and requests that bypass pacing, need no timer.

## Shared semaphores for `ConcurrentLimitLayer`

`ConcurrentLimitLayer` now uses asyncband 0.8. If you pass an `Arc<asyncband::semaphore::Semaphore>` to `with_semaphore` or `with_http_semaphore`, update your direct asyncband dependency to `0.8` and enable its `semaphore` feature. Semaphores from asyncband 0.7 no longer implement this version's `ConcurrentLimitSemaphore` trait.

## Service configuration durations

These Rust configuration fields now take `Option<std::time::Duration>`.

- `MokaConfig` and `MiniMokaConfig` previously took `Option<String>` for
  `time_to_live` and `time_to_idle`.
- `CloudflareKvConfig`, `MemcachedConfig`, and `RedisConfig` previously took
  `Option<opendal::raw::SignedDuration>` for `default_ttl`.
- The new `SftpConfig` fields `acquire_timeout` and `connect_timeout` default
  to 10 seconds when omitted. An explicit zero disables the corresponding timeout.

Set Rust fields with values such as `Some(Duration::from_secs(5))` from
`std::time`. The builder setters continue to accept `std::time::Duration`.
Configuration values still accept duration strings such as `"500ms"` and
`"PT0.5S"`. An omitted field or JSON `null` leaves the value unset.

Configuration decoding now rejects negative durations before a builder setter
can override them. Remove the negative value or supply a nonnegative duration.
Use `"0s"` or `"PT0S"` in place of `"-0s"`, `"-PT0S"`, or `"0s ago"`.

## `jiff` upgraded to 1.0

OpenDAL now uses `jiff` 1.0. `opendal::raw` re-exports `jiff::SignedDuration`,
and `opendal::raw::Timestamp` exposes its inner `jiff::Timestamp` through
`into_inner()` and `From` conversions. If your code uses these types directly,
upgrade your direct `jiff` dependency to `1.0`. jiff 1.0 requires Rust 1.85,
which is below OpenDAL's minimum supported Rust version.

`SystemTime::from(opendal::raw::Timestamp)` keeps its signature, but it can
still panic when the target's `SystemTime` cannot represent the timestamp,
matching the previous jiff 0.2 conversion. For example, wasm cannot represent
timestamps before the Unix epoch. Convert a `jiff::Timestamp` directly with
`SystemTime::try_from(timestamp)` and handle the error.

## reqsign 0.21 and crypto providers

OpenDAL now uses reqsign 0.21 (`reqsign-core` 4.0). Request signing runs through
a `reqsign_core::crypto::CryptoProvider`. The `opendal` facade defaults supply
RustCrypto for the enabled signing services and select the algorithms those
services use. The `reqsign-rustcrypto` feature enables all of RustCrypto's
default algorithms for the target. `object_store_opendal` enables this feature
by default.

If your application uses `opendal::raw::reqsign_context` for its own signing,
enable `reqsign-rustcrypto` to restore the full RustCrypto provider, or install
a process-wide provider. For example, facade defaults with only `services-fs`
supply no RustCrypto provider, and defaults with only `services-s3` supply
SigV4 HMAC without RSA, P-256, or AES-GCM.

If you use the facade with `default-features = false` or depend directly on
the split service crates, choose a provider for local signing and credential
providers that need cryptography. For the facade, enable RustCrypto as follows.

```toml
[dependencies]
opendal = { version = "0.60", default-features = false, features = [
  "services-s3",
  "reqsign-rustcrypto",
] }
```

Or install a process-wide provider before you build the operator. For example,
with `reqsign-crypto-boring`:

```toml
[dependencies]
opendal = { version = "0.60", default-features = false, features = ["services-s3"] }
reqsign-crypto-boring = "1.0"
```

```rust,ignore
use opendal::Operator;
use opendal::reqsign_core::crypto::install_default;
use opendal::services::S3;
use reqsign_crypto_boring::BoringCryptoProvider;

install_default(BoringCryptoProvider::new()).expect("install the crypto provider once");
let op = Operator::new(S3::default().bucket("bucket").region("us-east-1"))?;
```

With `default-features = false`, `auto-register-services` is off, so
`Operator::from_uri("s3://...")` returns `ErrorKind::Unsupported` until you call
`opendal::init_default_registry()` or register the service yourself.

For split-crate builds, enable `opendal-core/reqsign-rustcrypto` or call
`opendal_core::reqsign_core::crypto::install_default` before building the
operator. A provider installed before operator construction takes precedence
over RustCrypto.

When no provider is available, the result depends on where the operation
needs cryptography.

- When OpenDAL receives a missing-provider error directly from signing, it
  returns `ErrorKind::ConfigInvalid`. For example, S3 `presign_read` with
  static access keys returns this error.
- A credential provider can need cryptography while loading credentials.
  Reqsign's credential chain continues after a provider fails. If the chain
  yields no credential, OpenDAL can report `ErrorKind::Unexpected` with
  `failed to load signing credential` as the source. For example, this
  happens with Azure Blob `stat` when the chain contains only a configured
  client-certificate provider.
- Azure Blob `presign_read` can forward a supplied SAS without a crypto
  provider because the SAS already contains a signature.

On `wasm32-unknown-unknown`, Reqsign's RustCrypto provider lacks RSA
PKCS#1 v1.5 signing with SHA-256. GCS uses this operation to sign URLs
locally and to create RS256 assertions for OAuth token exchange with a
service-account key. Run these flows on a native target or install a
process-wide provider that supports this operation on your Wasm target
before building the operator.

If you implement reqsign traits such as `ProvideCredential` or `SignRequest`
against `opendal::reqsign_core`, update them to the `reqsign-core` 4.0 API, and
upgrade any direct `reqsign-*` dependencies to the releases that depend on
`reqsign-core` 4.0.

S3 presigning now requires a lifetime from 1 second to 604800 seconds (7 days).
reqsign encodes `X-Amz-Expires` in whole seconds, so a sub-second duration
encodes as `0`. `presign_read`, `presign_stat`, `presign_write`, and
`presign_delete` return an error for an encoded lifetime outside that range,
including with default features. Previously, OpenDAL signed these URLs without
checking the lifetime. Clamp the duration before you presign.

## Use standalone HTTP transport and executor adapters

Add the corresponding adapter crate as a direct dependency when constructing
a transport or executor explicitly.

- Import `opendal_http_transport_cyper::CyperTransport` in place of
  `opendal::CyperTransport` and remove the facade's `http-transport-cyper*`
  features. The `opendal-http-transport-cyper` crate enables Rustls by default.
  For native TLS, disable the adapter's default features and enable `native-tls`.
  Use `CyperTransport::new()` or `CyperTransport::default()` in place of the
  unit-struct literal.
- Import `opendal_executor_compio::CompioExecutor` from
  `opendal-executor-compio` in place of `opendal::executors::CompioExecutor`
  and remove the `executors-compio` feature from `opendal`.
- Import `opendal_executor_tokio::TokioExecutor` from
  `opendal-executor-tokio` in place of `opendal::executors::TokioExecutor`
  or `opendal_core::executors::TokioExecutor`.

In `opendal-core` 0.59.5, `Executor::new()` and `Executor::default()` used
Tokio automatically when `executors-tokio` was enabled. If you depend
directly on `opendal-core`, remove that feature, add `opendal-executor-tokio`,
and configure `TokioExecutor::default()` as described below to keep using
Tokio for concurrent operations.

Pass a transport to `HttpTransporter::new` or an executor to `Executor::with`
and set it on the operator's `OperationContext`. To supply a process-wide
default, call `HttpTransporter::install_default` or `Executor::install_default`.
If you use the `opendal` facade, disable `auto-register-services` and install
your custom default before calling `opendal::install_default()`.

The facade's `executors-tokio` and `http-transport-reqwest*` features select
its process-wide defaults. If you disable `auto-register-services` or your
linker omits the process constructor, call `opendal::install_default()` to
install the enabled defaults and register the `http` context factory when
Reqwest is enabled.

## Reqwest Rustls feature alias removal

In the published `opendal` 0.59.5, `reqwest-rustls-tls` enabled both
`http-transport-reqwest` and `http-transport-reqwest-rustls`.
`reqwest-rustls-no-provider-tls` enabled both `http-transport-reqwest` and
`http-transport-reqwest-rustls-no-provider`. Both aliases enabled Reqwest's
bundled `aws-lc-rs` provider even with `default-features = false` on `opendal`.

Replace either alias with `http-transport-reqwest` to keep the bundled provider.
This feature already enables `http-transport-reqwest-rustls`.

To switch to an application-supplied Rustls provider, enable
`http-transport-reqwest-rustls-no-provider` with `default-features = false` on
`opendal`. Cargo features are additive, so ensure no dependency enables
Reqwest's `rustls` feature. Install your provider with
`rustls::crypto::CryptoProvider::install_default` before constructing a
Reqwest client.

If reqwest selects Rustls without a built-in crypto provider, install a
process-wide provider before making a request with the default transport or
loading an operator whose `context.http.*` options build a client. Reqwest's
missing-provider panic invokes the configured panic hook. With panic unwinding
enabled, OpenDAL returns `ErrorKind::ConfigInvalid` and the same default
transport can make requests after installation. A `panic = "abort"` build aborts
if reqwest panics because the provider is missing.

## `PrometheusClientLayer` uses `prometheus-client` 0.26

`opendal-layer-prometheus-client` upgraded its `prometheus-client` dependency
from 0.25 to 0.26. Callers that pass a `&mut prometheus_client::registry::Registry`
to `PrometheusClientLayerBuilder::register` must update their direct
`prometheus-client` dependency to 0.26; a 0.25 `Registry` no longer satisfies
the signature.

## `OtelMetricsLayer` and `OtelTraceLayer` use OpenTelemetry 0.33

The `opendal-layer-otelmetrics` and `opendal-layer-oteltrace` crates now use
`opentelemetry` 0.33, and the `opendal-layer-tracing` examples use
`tracing-opentelemetry` 0.34. Update your direct `opentelemetry` crates to 0.33
when you pass a `Meter` to `OtelMetricsLayerBuilder::register` or install the
global OpenTelemetry tracer and meter providers used by these layers. A `Meter`
from `opentelemetry` 0.32 no longer satisfies the signature.

## Async backtraces for HTTP response bodies

OpenDAL removes `HttpBody::wrap_stream_next` and the
`AsyncBacktraceHttpTransport::read_body` frame. Both appeared only in
development revisions containing [#8614](https://github.com/apache/opendal/pull/8614).
OpenDAL 0.59.5 and the three 0.59.6 release candidates predate both.

Remove calls to `HttpBody::wrap_stream_next`. `AsyncBacktraceLayer` still frames
HTTP request dispatch (`HttpTransport::fetch`). While an operation consumes the
response body, inspect the enclosing service operation or reader frame. If you
consume `HttpBody` directly and need a dedicated frame, annotate the consuming
async function with `#[async_backtrace::framed]`.

## Raw API

### Path helper names

Use `build_absolute_path`, `build_rooted_absolute_path`, and
`build_relative_path` in place of `build_abs_path`, `build_rooted_abs_path`,
and `build_rel_path`, respectively. The old names are deprecated aliases.

### Open range streams that can end at EOF

`oio::Read::open` accepts EOF after a valid starting byte in a bounded
forward range. `BytesRange::to_content_range` now clamps such a range to the
available bytes. Keep using `oio::Read::read` for an exact bounded range.

### Submit tasks through `ConcurrentTasks::execute`

`raw::ConcurrentTasks::create_task` has been removed. Submit inputs with `execute()` and collect outputs in submission order with `next()`. These methods keep task ownership, completion accounting, and retry handling inside the queue. If code needs input data after successful completion, include that data in the factory's output type.

### `raw::oio::FlatLister` removed

`raw::oio::FlatLister` has been removed. Recursive listing simulation for services without native recursive listing is provided by `SimulateLayer` (enabled automatically with the default `auto-simulate` feature). Use `SimulateLayer` instead of constructing `oio::FlatLister` directly.

### `raw::OpDeleter` removed

Remove imports and construction of `raw::OpDeleter` when the value is unused.
If you used the type as a marker, define your own type, such as
`struct DeleteMarker;`. If the marker was part of your crate's public API,
make your type public and update your signatures or re-exports to use it.

To set deleter options, pass
[`options::DeleterOptions`][crate::options::DeleterOptions]
to [`Operator::deleter_options`][crate::Operator::deleter_options] or use
[`Operator::deleter_with`][crate::Operator::deleter_with], for example
`op.deleter_with().concurrent(4).await?`.

### Explicit executor and capability in `oio::MultipartCopier::new`

`raw::oio::IntoMultipartCopyContext` has been removed, and
`raw::oio::MultipartCopier::new` now takes `executor: Executor` and
`capability: Capability` as explicit parameters instead of a single
`impl IntoMultipartCopyContext` argument. Pass `executor` and `capability`
separately when constructing a `MultipartCopier`.

## Services

### MinIO, R2, and lakeFS S3 presets

`MinioConfig::endpoint` and `LakefsS3Config::root` now use `String` fields.
Assign the string directly in place of `Some(value)`. The lakeFS root starts
with a branch or reference, such as `dev/data`.

For explicit MinIO and R2 endpoints, use an HTTP(S) base URL, such as
`http://minio.example.com:9000` or `https://gateway.example.com/s3`. Keep the
bucket in the `bucket` field. The endpoint accepts a port and a base path. Move
credentials into the credential settings and omit query strings and fragments.

MinIO defaults to path-style addressing. To use a DNS endpoint configured with
`MINIO_DOMAIN`, call `Minio::enable_virtual_host_style(true)` or set
`enable_virtual_host_style=true` in URI or map configuration.

### 3FS conditional writes

`Hf3fs` no longer advertises `Capability::write_with_if_not_exists`. Earlier
revisions of `main` used `if_not_exists` to open the final path with exclusive
creation. An existing file caused `ErrorKind::ConditionNotMatch`. A new file
could become visible before the write finished, and a failed or aborted write
could leave a partial file.

`write_with(...).if_not_exists(true)` and `writer_with(...).if_not_exists(true)`
now return `ErrorKind::Unsupported` before any service I/O, regardless of whether
the target exists.

To publish a complete file atomically only when the target is absent, switch to
a service whose operator advertises `write_with_if_not_exists` and keep
`if_not_exists(true)`. Use a plain 3FS write only if overwriting is acceptable.
A separate existence check leaves a race between the check and the write.

### SFTP uses a built-in SSH client

The SFTP service no longer runs the system `ssh` executable, so it works
without an OpenSSH client and builds on Windows. This changes how the service
finds its settings:

- It does not read `~/.ssh/config`. Set `endpoint`, `user`, and `key`
  explicitly. The default user comes from the `USER` or `USERNAME`
  environment variable.
- `known_hosts_strategy = "accept"` no longer records new host keys. Use
  `add` to record them. `add` writes host names in plain text and rejects a
  new host if it cannot record the key.
- When `key` is set, the service authenticates only with that key. When it is
  not set, the service tries the SSH agent on Unix, then `~/.ssh/id_rsa`,
  `~/.ssh/id_ecdsa`, and `~/.ssh/id_ed25519`. User certificates are not
  supported.
- `control_directory` is deprecated and has no effect.

For `ProxyJump`, passphrase-protected keys, and Windows, read "Differences
from the OpenSSH client" in the
[`Sftp` documentation](https://docs.rs/opendal-service-sftp/latest/opendal_service_sftp/struct.Sftp.html).

### Custom credential providers

`credential_provider` replaces `credential_provider_chain` across service
builders and accepts either a single Reqsign provider or a
`ProvideCredentialChain`. Use `opendal::reqsign_core` and the service's
`reqsign_*` re-export under `opendal::services` for matching types.

- On `S3`, `Oss`, `Azblob`, `Azdls`, `Azfile`, and `Swift`, replace
  `credential_provider_chain(chain)` with `credential_provider(chain)` or
  pass a single provider directly. Each call replaces any earlier custom
  provider, and the service uses the last supplied provider or chain in place
  of its built-in credential sources.
- On `Gcs` and `GcsGrpc`, replace `credential_provider_chain(chain)` with
  `credential_provider(chain)`. The old `credential_provider_chain` cleared
  earlier custom providers. `credential_provider` has always prepended its
  argument. The service tries custom providers before the configured token,
  inline credentials, credentials file, and default discovery. A supplied chain
  keeps its own order. Omit any calls that the old chain setter discarded.
  For example, migrate
  `credential_provider(a).credential_provider_chain(c).credential_provider(b)`
  to `credential_provider(c).credential_provider(b)`. The service tries `b`
  first, then the providers in `c`, then the configured and default sources.
- On `Gdrive` and `Seafile`, the last `credential_provider` call supplies
  the credential source in place of built-in authentication. Direct provider
  failures surface as signing errors.

### Redb requires `redb` 5

`RedbBuilder::database` takes an `Arc<redb::Database>`, so the `redb` version OpenDAL builds
with appears in your dependency graph. `opendal` now depends on `redb` 5. Upgrade your own
`redb` dependency to `5.x` when you pass an externally created database to the builder.

`redb` 5 changed the file locking protocol. Open the same database file with matching `redb` 5.x
versions in every process, because `redb` 5 does not reliably detect a `redb` 4.2 or earlier
process that keeps the file open.

Existing databases need no data migration. `redb` 5 changed the encoding of `Option<&str>`,
`Option<String>`, `Option<bool>`, and `Option<char>` only, and the Redb service stores entries
in a `TableDefinition<&str, &[u8]>` table.

### RocksDB on-disk compatibility

The bundled native RocksDB version changed from 10.4.2 to 11.8.1. If you
supply an external RocksDB library, check the version your build links to.
RocksDB 11.8.1 cannot read block-based SST files in format 0 or 1, so it can
fail to open a database that still uses either format. It writes new
block-based SST files in format 7 by default.

Before opening an existing directory with the upgraded build, keep a
restorable pre-upgrade copy and test the upgrade on a separate copy. For
format 0 or 1 files, follow the full-compaction upgrade path in the
[RocksDB release history](https://github.com/facebook/rocksdb/blob/v11.8.1/HISTORY.md#L155-L188).

In a native rollback test, RocksDB 9.11.2 rejected the format-7 SST file
written by 11.8.1. To roll back to 9.11.2 after format-7 files have been
written, use a pre-upgrade copy verified with 9.11.2. RocksDB 10.4.2
supports format 7 and read data written by 11.8.1 in a separate native
rollback test.

## Zig binding

`Operator.read()` returns `Bytes`. Use `slice()` to borrow the data and defer
`deinit()` to release the allocation. The scheme passed to `Operator.init()`
and paths passed to operator methods, including both paths for `copy()` and
`rename()`, now use `[:0]const u8`. String literals still work directly.

```diff
-fn printObject(op: *const opendal.Operator, path: []const u8) !void {
-    const data = try op.read(path);
-    std.debug.print("{s}\n", .{data});
+fn printObject(op: *const opendal.Operator, path: [:0]const u8) !void {
+    var data = try op.read(path);
+    defer data.deinit();
+    std.debug.print("{s}\n", .{data.slice()});
 }
```

Use `std.fmt.allocPrintZ` in place of `std.fmt.allocPrint` to format a path at
runtime. Use `allocator.dupeZ(u8, input)` for an existing slice, such as a
scheme or path from application configuration. Free the allocated string with
the same allocator.

```diff
-const path = try std.fmt.allocPrint(allocator, "/object-{d}.txt", .{id});
+const path = try std.fmt.allocPrintZ(allocator, "/object-{d}.txt", .{id});
 defer allocator.free(path);
 try printObject(op, path);
```

`Entry.path()` and `Entry.name()` return `OwnedString`. The same ownership
rules apply to `OperatorInfo.scheme()`, `root()`, and `name()`, and to values
returned by the optional metadata getters `contentType()` and `etag()`. Keep
each result in a single owner and use its slice before calling `deinit()`.
`OwnedString.slice()` preserves the NUL sentinel, so an entry path can be
passed directly to another operator method while the owner is alive.

```diff
-const path = entry.path();
-const name = entry.name();
-std.debug.print("{s}: {s}\n", .{ path, name });
+var path = entry.path();
+defer path.deinit();
+var name = entry.name();
+defer name.deinit();
+std.debug.print("{s}: {s}\n", .{ path.slice(), name.slice() });
```

`lastModified()` returns an `i64` timestamp in milliseconds since the Unix
epoch, or `-1` when absent. Update exhaustive switches for `Code.CANCELLED`
and `error.Cancelled` in `OpendalError`.

# Upgrade to v0.59

## Public API

### Construct `Metadata` with `MetadataBuilder`

`Metadata::new`, `Default`, direct metadata setters, and `with_*` methods have been removed. Construct metadata with `MetadataBuilder::file(content_length)`, `MetadataBuilder::dir()`, or `MetadataBuilder::unknown()`, set optional fields on the builder, then call `build()`:

```diff
-let mut metadata = Metadata::new(EntryMode::FILE);
-metadata.set_content_length(size);
-metadata.set_content_type("text/plain");
+let mut builder = MetadataBuilder::file(size);
+builder.content_type("text/plain");
+let metadata = builder.build();
```

Consume existing metadata with `into_builder()` when creating a modified value. Use `set_file(content_length)`, `set_dir()`, or `set_unknown()` on the builder to change its mode.

`Metadata::user_metadata()` now returns a borrowed `UserMetadata` view instead of `&HashMap<String, String>`. The view supports `get`, `len`, `is_empty`, and `IntoIterator`; collect owned string pairs at boundaries that require a map.

Every file `Metadata` contains an explicit full-object content length by construction. Raw services use `Unknown` for incomplete metadata and promote it with `set_file(content_length)` only when the full length is authoritative.

Compact metadata and finalized raw-operation value blocks are limited to `u16::MAX` encoded bytes, including indexes. `MetadataBuilder::build`, raw option freezing, and raw listed-entry construction panic when a block exceeds this bound.

### Delete inputs use `DeleteOptions`

`DeleteInput` has been removed. Pass `(String, DeleteOptions)` to `Deleter`, delete iterators, streams, and sinks when an entry needs options. Plain paths and `Entry` values remain supported through `IntoDeleteInput`. Custom `IntoDeleteInput` implementations must now return `(String, DeleteOptions)` from `into_delete_input`. `(String, OpDelete)` is no longer accepted by the public delete APIs because raw arguments are already capability-resolved.

```diff
-deleter.delete(DeleteInput {
-    path,
-    version,
-    recursive: false,
-});
+deleter.delete((
+    path,
+    DeleteOptions {
+        version,
+        ..Default::default()
+    },
+));
```

### Existing option and capability literals require defaults

OpenDAL added fields to `Capability`, `ReadOptions`, `ReaderOptions`, `StatOptions`, `WriteOptions`, `DeleteOptions`, and `CopyOptions`. Code that constructs any of these types with an exhaustive struct literal must initialize the new fields. Prefer update syntax so later additions remain source-compatible:

```rust
use opendal_core::Capability;
use opendal_core::options::DeleteOptions;

let options = DeleteOptions {
    recursive: true,
    ..Default::default()
};

let capability = Capability {
    read: true,
    ..Default::default()
};
```

### Conditional errors distinguish conflicts

Failed conditions supplied through operation options return `ErrorKind::ConditionNotMatch`. Conflicts reported independently by a service return the new `ErrorKind::Conflict`; inspect `Error::is_temporary()` to decide whether the receiving OpenDAL layer can replay the same operation. Unsupported conditions return `ErrorKind::Unsupported`, and a missing target observed by `stat` or `read` remains `ErrorKind::NotFound` even when the request was conditional. Update error recovery code that previously treated every service conflict as `ConditionNotMatch` or `Unexpected`.

## Raw API

### `OpCopier` merged into `OpCopy`

`OpCopier` has been removed. `Service::copy` and `ServiceDyn::copy_dyn` now receive a single `OpCopy` argument, and raw services read `chunk`, `concurrent`, and `source_content_length_hint` from `OpCopy`.

### Raw operation arguments are frozen from public options

Public `with_*` mutation methods have been removed from `OpRead`, `OpStat`, `OpWrite`, `OpDelete`, `OpCopy`, and `OpList`. Construct non-empty read, stat, list, and restore arguments by converting the corresponding public `*Options`. Use the capability-aware `from_options(&capability, options)` constructors for `OpWrite`, `OpDelete`, `OpCopy`, and `OpCompose`; `new` and `Default` remain available for empty arguments.

The direct `From<WriteOptions>`, `From<DeleteOptions>`, and `From<CopyOptions>` conversions have been removed. The capability-aware constructors lower `if_not_changed` before freezing, so raw arguments contain only service-ready primitive conditions. `OpWrite::from_options` still returns `(OpWrite, OpWriter)`, while copy execution settings now live directly in `OpCopy`. `OpWrite::user_metadata()` returns the same borrowed `UserMetadata` view as `Metadata`.

### Listed entries contain finalized metadata

`raw::oio::Entry::set_mode` and `metadata_mut` have been removed. Build the final `Metadata` first and pass it to `raw::oio::Entry::new` or `with`. To modify an existing raw entry, consume it with `into_parts`, rebuild its metadata, and construct a replacement entry:

```rust
use opendal_core::MetadataBuilder;
use opendal_core::raw;

let entry = raw::oio::Entry::new("path", MetadataBuilder::file(0).build());
let (path, metadata) = entry.into_parts();
let mut builder = metadata.into_builder();
builder.content_type("text/plain");
let entry = raw::oio::Entry::new(&path, builder.build());
```

The metadata mode must continue to match the path: directory paths end in `/`, while file paths do not.

### Do not use numeric `Operation` discriminants

The new `Compose` and `Restore` variants changed the implicit numeric discriminants of later `Operation` variants. Code that casts `Operation` with `as usize` must migrate to `Operation::into_static()` or `Display` for stable operation names. `Operation` has no numeric representation contract.

## Services

### Duration config fields use `SignedDuration`

The public `default_ttl` fields on `CloudflareKvConfig`, `MemcachedConfig`, and `RedisConfig` now use `Option<raw::SignedDuration>` instead of `Option<std::time::Duration>`. This allows configuration maps and serialized configuration to parse duration strings. Direct config construction can use the re-exported duration type:

```diff
-default_ttl: Some(std::time::Duration::from_secs(30)),
+default_ttl: Some(opendal::raw::SignedDuration::from_secs(30)),
```

The corresponding builder methods continue to accept `std::time::Duration`.

# Upgrade to v0.58

## Public API

### `Operator::new` returns a finished operator

`Operator::new(builder)` now returns `Result<Operator>` directly. Remove the old `finish()` call from construction code:

```diff
- let op = Operator::new(builder)?.finish();
+ let op = Operator::new(builder)?;
```

### Runtime composition APIs consolidated

Operator runtime resources now live in `OperationContext`, which is exported from the crate root instead of `raw`.

- Replace `raw::OperationContext` imports with `opendal::OperationContext`.
- Replace `Operator::http_transport(...)` and `Operator::executor(...)` with `Operator::with_context(...)`.
- Replace `Operator::from_service(...)` with `Operator::from_parts(ctx, service)`.
- Replace `Operator::inner()`, `Operator::into_inner()`, and `Operator::executor_ref()` with `service()`, `context()`, or `into_parts()` depending on whether you need borrowed or owned composed state.
- `Operator::from_inner(...)` is deprecated; use `Operator::from_parts(...)`.

### Native and full capability APIs removed

`OperatorInfo::native_capability()` has been removed. `OperatorInfo::capability()` is now the public availability contract for the composed operator stack.

### Suffix reads use public `BytesRange`

`BytesRange` is now part of the public type layer. Reader APIs accept values convertible into `BytesRange`, and suffix reads can be requested with `BytesRange::suffix(size)`. Code that imported raw HTTP range helpers should use `opendal::BytesRange` instead.

## Raw API

### Services and layers use the new composition boundary

Out-of-tree services must implement `raw::Service` instead of the old accessor pipeline. Services now return immutable identity through `ServiceInfo`, report availability through `capability()`, and receive `&OperationContext` at each operation boundary.

Out-of-tree layers must implement `Layer::apply_service` and, when they replace runtime resources, `Layer::apply_context`. The old typed layer pipeline, including `TypedLayer`, `RuntimeResourceLayer`, `TypeEraseLayer`, `OperatorBuilder<S>`, and `typed_layer`, has been removed.

### Stateful operation factories are synchronous

`Service` and `ServiceDyn` factories for `read`, `write`, `delete`, `list`, and `copy` now return OIO bodies synchronously. Move asynchronous work into the returned body implementation instead of returning `(Rp*, body)` futures from the factory.

### Removed raw helpers

The unused `raw::AtomicContentLength`, `raw::PathCacher`, and `raw::PathQuery` helpers have been removed. The `internal-path-cache` feature has also been removed.

# Upgrade to v0.57

## Public API

### Read response metadata

Read operations can now expose metadata returned by the underlying service while opening the read response. `Reader::metadata()` returns the complete object metadata already observed by this reader, and `BufferStream::metadata()` can open the read response and return metadata before the response body is consumed.

`Operator::read`, `read_with`, and `read_options` still return `Buffer`.

### Copy APIs return `Metadata`

`Operator::copy`, `copy_options`, `copy_with`, and their blocking equivalents now return `Metadata` instead of `()`, matching write completion behavior.

Out-of-tree raw services and layers that implement copy must migrate to the new copier flow:

- `Access::copy` returns `(RpCopy, Self::Copier)`.
- `Access` implementations define a `type Copier`.
- `oio::Copy::close` returns the server-side completion `Metadata`.

### `RetryInterceptor::intercept` takes `RetryEvent`

`RetryInterceptor::intercept` now receives a single `RetryEvent<'_>` argument instead of `(&Error, Duration)`. The event carries the operation being retried and a 1-based retry attempt counter, and is `#[non_exhaustive]` so future fields can be added without another break.

### HTTP metrics include `service_operation`

HTTP metrics emitted by the metrics layers now include a `service_operation` label for backend-specific request names such as `GetObject` or `UploadPart`. Metrics consumers and dashboards that assume the previous HTTP metric label set must be updated.

## Raw API

### `RpRead` carries optional `Metadata`

`RpRead` now carries optional complete object `Metadata` observed while opening a read operation. The old size/range fields have been removed.

Out-of-tree services should return:

- `RpRead::new(metadata)` when the read response natively provides metadata.
- `RpRead::default()` when the service does not provide read metadata.

The `metadata.content_length()` value must describe the full object size, even for range reads.

## Services

### `allow_anonymous` renamed to `skip_signature`

S3-compatible services now use `skip_signature` to describe requests that bypass credential loading and request signing:

- For S3, OSS, and GCS, `allow_anonymous` is kept as a deprecated compatibility alias. New code should use `skip_signature()` on builders or `skip_signature = true` in config.
- For TOS, migrate from `allow_anonymous(true)` / `allow_anonymous = true` to `skip_signature()` / `skip_signature = true`.
- For GCS, the behavior changed from fallback-on-credential-error to an unconditional signing bypass. If requests should be signed, do not set either `skip_signature` or the deprecated `allow_anonymous` alias.

### Hugging Face `repo_type` is required

The Hugging Face service no longer defaults `repo_type` to `model`. Set it explicitly when constructing the service:

```diff
 let builder = opendal_service_hf::Hf::default()
+    .repo_type("model")
     .repo_id("username/repo");
```

For config maps and environment-driven setup, add `repo_type = "model"` or the correct repository type: `model`, `dataset`, `space`, or `bucket`.

The service also adds a `download_mode` option. The default is `xet`; set `download_mode = "http"` to force plain HTTP downloads.

### TOS versioning option removed

`TosBuilder::enable_versioning` and `TosConfig::enable_versioning` have been removed. TOS now declares versioned stat/read/delete capabilities natively.

# Upgrade to v0.56

## Public API

### Deprecated HTTP client builder hooks removed

The long-deprecated `http_client` customization hooks on service builders have been removed. Configure custom HTTP behavior with the layered HTTP client APIs instead of mutating service builders directly.

### `TimeoutLayer::with_speed` removed

`TimeoutLayer::with_speed` has been removed after a deprecation cycle. Use `with_io_timeout` to enforce per-IO deadlines instead.

## Raw API

### Test helpers moved to `opendal_testkit`

The old `opendal::raw::tests` module has been split into the standalone `opendal-testkit` crate. If you maintain out-of-tree services or integrations, replace imports from `opendal::raw::tests` with `opendal::tests` or depend on `opendal-testkit` directly.

# Upgrade to v0.55

## Public API

### Timestamp types now come from `jiff`

All public metadata APIs that previously exposed `chrono::DateTime<Utc>` now use `jiff::Timestamp`. For example, `Metadata::last_modified()` and related setters return/accept `Timestamp` values (`rust/core/src/types/metadata.rs`). Update downstream crates to depend on `jiff` if they manipulate these timestamps or convert them to other formats.

### Scheme handling is string-based

`OperatorInfo::scheme()` now returns `&'static str` instead of `Scheme`, and `Operator::via_iter` accepts `impl AsRef<str>` (typically the `services::*_SCHEME` constants). Additionally, the deprecated constructors `Operator::from_map` and `Operator::via_map` have been removed. Migrate any code that relied on the enum variants or the removed constructors to the new string-based constants and `from_iter`/`via_iter`.

### List APIs only support `versions`

`OpList::with_version()`/`version()` and `Capability::list_with_version` have been removed after a long deprecation cycle. Use `with_versions()`/`versions()` on `OpList` and read `Capability::list_with_versions` instead.

### `S3Builder::security_token` removed

`S3Builder` no longer exposes the deprecated `security_token()` helper. Use `session_token()` exclusively when configuring temporary credentials.

### KV-style services no longer pretend to support `list`

Services that never returned meaningful results for `Operator::list` (such as D1, FoundationDB, GridFS, Memcached, MongoDB, MySQL, Persy, PostgreSQL, Redb, Redis, SurrealDB, TiKV, etc.) now return explicit `Unsupported` errors from their service implementations. Those features will be implemented later.

## Raw API

### Deprecated KV adapters removed

The legacy `opendal::raw::adapters::{kv, typed_kv}` modules have been deleted. Services should directly implement `Access` instead of depending on the adapters. Remove the corresponding imports and shim layers from any out-of-tree services.

# Upgrade to v0.54

## Public API

### RFC-6189: Remove Native Blocking Support

OpenDAL v0.54 implements [RFC-6189](https://github.com/apache/opendal/pull/6189), which removes all native blocking support in favor of using `block_on` from async runtimes.

The following breaking changes have been made:

- `blocking::Operator` can no longer be used within async contexts
- Using blocking APIs now requires an async runtime
- All `Blocking*` types have been moved to the `opendal::blocking` module

To migrate:

```diff
- use opendal::BlockingOperator;
+ use opendal::blocking::Operator;
```

### RFC-6213: Options Based API

OpenDAL v0.54 implements [RFC-6213](https://github.com/apache/opendal/pull/6213), which introduces options-based APIs for more structured and extensible operation configuration.

New APIs added:

- `read_options(path, ReadOptions)`
- `write_options(path, data, WriteOptions)`
- `list_options(path, ListOptions)`
- `stat_options(path, StatOptions)`
- `delete_options(path, DeleteOptions)`

Example usage:

```rust
// Read with options
let options = ReadOptions::new()
    .range(0..1024)
    .if_match("etag");
let data = op.read_options("path/to/file", options).await?;

// Write with options
let options = WriteOptions::new()
    .content_type("text/plain")
    .cache_control("max-age=3600");
op.write_options("path/to/file", data, options).await?;
```

### Remove `stat_has_xxx` and `list_has_xxx` APIs

All `stat_has_*` and `list_has_*` capability check APIs have been removed. Instead, check capabilities directly on the `Capability` struct:

```diff
- if op.info().capability().stat_has_content_length() {
+ if op.info().capability().stat.content_length {
    // ...
}
```

### Fix `with_user_metadata` signature

The signature of `with_user_metadata` has been changed. Please update your code accordingly if you use this method.

### Services removed due to lack of maintainer

The following services have been removed due to lack of maintainers:

- `atomicserver`
- `icloud`
- `nebula-graph`

If you need these services, please consider maintaining them or use alternative services.

### `Operator::http_client` replaces `update_http_client`

The `Operator::update_http_client()` method has been replaced by `Operator::http_client`:

```diff
- op.update_http_client(client);
+ op = op.http_client(client);
```

### Expose `presign_xxx_options` API

New options-based presign APIs have been exposed:

```rust
let options = PresignOptions::new()
    .expire(Duration::from_secs(3600));

let url = op.presign_read_options("path/to/file", options).await?;
```

## Raw API

### Remove native blocking support

All native blocking implementations have been removed from the raw API. Services and layers no longer need to implement blocking-specific methods.

# Upgrade to v0.53

## Public API

### Supabase service is now an S3-compatible servcice

Supabase Storage is now an S3-compatible service instead: https://github.com/supabase/storage.

We removed the supabase native service support in OpenDAL v0.53. Users who want to access Supabase Storage can use the S3 service instead.

### All metrics related layers have been refactored

All metrics layers have been refactored:

- `PrometheusLayer`
- `PrometheusClientLayer`
- `MetricsLayer`

They are now provides more metrics and more detailed information. All their public API have been redesigned.

For more details, please refer to `opendal::layers::observe`'s module documentation.

### `Operator::default_executor` has been replaced by `Operator::executor`

In opendal v0.53, we introduced a new concept of `Context` which is used to store the context of the current operator. Thanks to this design, we can now get and set the `executor` and `http_client` for given Operator instead.

All services `http_client` API has been deprecated and replaced by `Operator::update_http_client` API.

### OpenDAL MSRV bumped to `1.82`

Since v0.53, OpenDAL will require Rust 1.82.0 or later to build.

## Raw API

### Operation enum merge

To reduce the complexity of the `Operation`, we have merged the duplicated `Operation`.

For example:

- `Operation::ReaderRead` has been merged into `Operation::Read`
- `Operation::BlockingRead` has been merged into `Operation::Read`

# Upgrade to v0.52

## Public API

### RFC-5556: Write Returns Metadata

Since v0.52, all write APIs in OpenDAL have been updated to return `Metadata` instead of `()`. This metadata includes useful information provided by the service, such as `content-length`, `etag`, `version`, and `last-modified`.

This feature is not fully ready yet, and many available metadata fields are still not returned. Please visit [Tracking Issues of RFC-5556: Write Returns Metadata](https://github.com/apache/opendal/issues/5557) for progress and contributions.

Affected API:

- `opendal::Operator::write`
- `opendal::Operator::write_with`
- `opendal::Operator::writer::close`
- `opendal::raw::oio::Write::close`

### Github Actions Cache (ghac) service v2

As [requested](https://github.com/apache/opendal/issues/5620) by GitHub, we have upgraded our GHAC service to ensure compatibility with the latest GitHub Actions cache API.

By upgrading to OpenDAL v0.52, your services will continue functioning after the deprecation of the legacy service (2025/03/01). GHES does not yet support GHAC v2, but OpenDAL has handled this properly to prevent any disruptions.

ghac service doesn't support `delete` anymore, please use github's API to delete cache instead.

This upgrade is mandatory and enabled by default using an environment variable in the GitHub CI environment. No changes are required at the code level.

### Breaking Changes in Dependencies

- `OtelTraceLayer` and `OtelMetricsLayer`'s dependence `opentelemetry` bumped to `0.28`
- `PrometheusClientLayer`'s dependence `prometheus-client` bumped to `0.23.1`

# Upgrade to v0.51

## Public API

### New VISION: One Layer, All Storage

OpenDAL has refined its vision to **One Layer, All Storage**, driven by the following core principles: **Open Community**, **Solid Foundation**, **Fast Access**, **Object Storage First**, and **Extensible Architecture**.

Explore the detailed vision at [OpenDAL Vision](https://opendal.apache.org/vision).

### RFC-5313: Remove Metakey

OpenDAL v0.51 implements [RFC-5313](https://github.com/apache/opendal/pull/5313), which removes the concept of metakey.

The following structs have been removed:

- `Metakey`

The following APIs have been removed:

- `list_with(path).metakey()`

Users no longer need to pass the metakey into the list. Instead, services will make their best effort to return as much metadata as possible. Users can check items like `Capability::list_has_etag` before making a call.

### Remove not used capability: `write_multi_align_size`

The capability `write_multi_align_size` is not utilized by any services, and we have no plans to support it in the future; therefore, we have removed it.

### CapabilityCheckLayer and CorrectnessCheckLayer

OpenDAL used to perform capability checks for all services, but since v0.51, it only conducts checks that impact data correctness like `write_with_if_not_exists` or `delete_with_version` by default in the `CorrectnessCheckLayer`. If users wish to verify other non-critical capabilities like `write_with_content_type` or `write_with_cache_control`, they should manually enable the `CapabilityCheckLayer`.

### RFC-3911: Deleter API

OpenDAL v0.51 implements [RFC-3911](https://github.com/apache/opendal/pull/3911), which adds `Deleter` in OpenDAL to replace `batch` operation.

The following new APIs have been added:

- [`Operator::delete_iter`]
- [`Operator::delete_try_iter`]
- [`Operator::delete_stream`]
- [`Operator::delete_try_stream`]
- [`Operator::deleter`]
- [`Deleter::delete`]
- [`Deleter::delete_iter`]
- [`Deleter::delete_try_iter`]
- [`Deleter::delete_stream`]
- [`Deleter::delete_try_stream`]
- [`Deleter::flush`]
- [`Deleter::close`]
- [`Deleter::into_sink`]
- `DeleteInput`
- [`IntoDeleteInput`]
- [`FuturesDeleteSink`]

The following APIs have been deprecated and will be removed in the future releases:

- `Operator::remove` (replace with [`Operator::delete_iter`])
- `Operator::remove_via` (replace with [`Operator::delete_stream`])

As a result of this change, the `limit` and `with_limit` APIs on `Operator` have also been deprecated; they are currently no-ops.

## Raw API

### `adapter::kv` now returns `Scanner` instead of `Vec<String>`

To support returning key-value entries in a streaming manner instead of loading them all into memory, OpenDAL updated its adapter API to return a `Scanner` instead of a `Vec<String>`.

```diff
- async fn scan(&self, path: &str) -> Result<Vec<String>>
+ async fn scan(&self, path: &str) -> Result<Self::Scanner>
```

All services intending to implement `kv::Adapter` should adhere to this API change.

## Align `metadata` API to `info`

OpenDAL changes it's old `metadata` API to `info` to align with the new `AccessorInfo` struct.

```diff
- fn metadata(&self) -> Arc<AccessorInfo>
+ fn info(&self) -> Arc<AccessorInfo>
```

### Remove not used struct: `RangeWriter`

The struct `RangeWriter` is not utilized by any services, and we have no plans to support it in the future; therefore, we have removed it.

# Upgrade to v0.50

## Public API

### `services-postgresql`'s connect string now supports only URL format

Previously, it supports both URL format and key-value format. After switching the implementation from `tokio-postgres` to `sqlx`, the service now supports only the URL format.

### `list` now returns path itself

Previously, `list("a/b")` would not return `a/b` even if it does exist. Since v0.50.0, this behavior has been changed. OpenDAL will now return the path itself if it exists. This change applies to all cases, whether the path is a directory or a file.

### Refactoring of the metrics-related layer

In OpenDAL v0.50.0, we did a refactor on all metrics-related layers. They are now sharing the same underlying implementations. `PrometheusLayer`, `PrometheusClientLayer` and `MetricsLayer` are now have similar public APIs and exactly the same metrics value.

# Upgrade to v0.49

## Public API

### `Configurator` now returns associated builder instead

`Configurator` used to return `impl Builder`, but now it returns associated builder type directly. This will allow users to use the builder in a more flexible way.

```diff
impl Configurator for MemoryConfig {
-    fn into_builder(self) -> impl Builder {
+    type Builder = MemoryBuilder;
+    fn into_builder(self) -> Self::Builder {
        MemoryBuilder { config: self }
    }
}
```

### `LoggingLayer` now accepts `LoggingInterceptor`

`LoggingLayer` now accepts `LoggingInterceptor` trait instead of configuration. This change will allow users to customize the logging behavior more flexibly.

```diff
pub trait LoggingInterceptor: Debug + Clone + Send + Sync + Unpin + 'static {
    fn log(
        &self,
        info: &AccessorInfo,
        operation: Operation,
        context: &[(&str, &str)],
        message: &str,
        err: Option<&Error>,
    );
}
```

Users can now implement the log in the way they want.

# Upgrade to v0.48

## Public API

### Typo in `customized_credential_load`

Since v0.48, the `customed_credential_load` function has been renamed to `customized_credential_load` to fix the typo of `customized`.

```diff
- builder.customed_credential_load(v);
+ builder.customized_credential_load(v);
```

### S3 service rename `security_token` to `session_token`

[In 2014 Amazon switched](https://aws.amazon.com/blogs/security/a-new-and-standardized-way-to-manage-credentials-in-the-aws-sdks/) from `AWS_SECURITY_TOKEN` to `AWS_SESSION_TOKEN`. To be consistent with the naming of AWS STS, we have renamed the `security_token` field to `session_token` in the S3 service.

```diff
- builder.security_token(v);
+ builder.session_token(v);
```

### Operator `from_iter` and `via_iter` replaces `from_map` and `via_map`

Since v0.48, Operator's new APIs `from_iter` and `via_iter` methods have deprecated the `from_map` and `via_map` methods.

```diff
- Operator::from_map::<Fs>(map)?;
+ Operator::from_iter::<Fs>(map)?;
```

New API `from_iter` and `via_iter` should cover all use cases of `from_map` and `via_map`.

### Service builder now takes ownership

Since v0.48, all service builder now takes ownership `self` instead of `&mut self`. This change will allow users to configure the service in a more flexible way.

```diff
- let mut builder = S3::default();
- builder.bucket("test");
- builder.root("/path/to/root");
+ let builder = S3::default().bucket("test").root("/path/to/root");
  let op = Operator::new(builder)?;
```

## Raw API

### `oio::Write::write` will write the whole buffer

Starting from version 0.48, `oio::Write::write` now writes the entire buffer. This update aligns the API more closely with `oio::Read::read` and simplifies the implementation of concurrent writing.

```diff
  trait Write {
-     fn write(&mut self, bs: Buffer) -> impl Future<Output = Result<usize>>;
+     fn write(&mut self, bs: Buffer) -> impl Future<Output = Result<()>>;
  }
```

`write` will now return `Result<()>` instead of `Result<usize>`. The number of bytes written can be obtained from the buffer's length.

### `Access::metadata()` will return `Arc<AccessInfo>`

Starting from version 0.48, `Access::metadata()` will return `Arc<AccessInfo>` instead of `AccessInfo`. This change is intended to improve performance and reduce memory usage.

```diff
  trait Access {
-     fn metadata(&self) -> AccessInfo;
+     fn metadata(&self) -> Arc<AccessInfo>;
  }
```

### `MinitraceLayer` renamed to `FastraceLayer`

The `MinitraceLayer` has been renamed to `FastraceLayer` to respond to the [transition from `minitrace` to `fastrace`](https://github.com/tikv/minitrace-rust/issues/229).

```diff
- use opendal::layers::MinitraceLayer;
+ use opendal::layers::FastraceLayer;
```

### Use `Configurator` to replace `Builder::from_config`

Since v0.48, the `Builder::from_config` and `Builder::from_map` method has been replaced by the `Configurator` trait. The `Configurator` trait provides a more flexible and extensible way to configure OpenDAL.

Service implementers should update their code to use the `Configurator` trait instead:

```rust
impl Configurator for MemoryConfig {
    type Builder = MemoryBuilder;
    fn into_builder(self) -> Self::Builder {
        MemoryBuilder { config: self }
    }
}

impl Builder for MemoryBuilder {
    const SCHEME: Scheme = Scheme::Memory;
    type Config = MemoryConfig;

    fn build(self) -> Result<impl Access> {
        ...
    }
}
```

# Upgrade to v0.47

## Public API

### Reader `into_xxx` APIs

Since v0.47, `Reader`'s `into_xxx` APIs requires `async` and returns `Result` instead.

```diff
- let r = op.reader("test.txt").await?.into_futures_async_read(1024..2048);
+ let r = op.reader("test.txt").await?.into_futures_async_read(1024..2048).await?;
```

Affected API includes:

- `Reader::into_futures_async_read`
- `Reader::into_bytes_stream`
- `BlockingReader::into_std_read`
- `BlockingReader::into_bytes_iterator`

## Raw API

### Bring Streaming Read Back

As explained in [core: Bring Streaming Read Back](https://github.com/apache/opendal/issues/4672), we do need read streaming back for better performance and low memory usage.

So our `oio::Read` changed back to streaming read instead:

```diff
trait Read {
-  async fn read(&self, offset: u64, size: usize) -> Result<Buffer>;
+  async fn read(&mut self) -> Result<Buffer>;
}
```

All services and layers should be updated to meet this change.

# Upgrade to v0.46

## Public API

### MSRV Changed to 1.75

Since 0.46, OpenDAL requires Rust 1.75.0 or later to use features like [`RPITIT`](https://rust-lang.github.io/rfcs/3425-return-position-impl-trait-in-traits.html) and [`AFIT`](https://rust-lang.github.io/rfcs/3185-static-async-fn-in-trait.html).

### Services Feature Flag

Starting with version 0.46, OpenDAL only includes the memory service by default to prevent compiling unnecessary service code. To use other services, please activate their respective feature flags.

Additionally, we have removed all `reqwest`-related feature flags:

- Users must now directly use `reqwest`'s feature flags for options like `rustls`, `native-tls`, etc.
- The `rustls` feature is no longer enabled by default; it must be activated manually.
- OpenDAL no longer offers the `trust-dns` option; users should configure the client builder directly.

### Range Based Read

Since v0.46, OpenDAL transformed it's Read IO trait to range based instead of stateful poll based IO. This change will make the IO more efficient, easier for concurrency and ready for completion based IO.

`opendal::Reader` now have APIs like:

```rust
let r = op.reader("test.txt").await?;
let buf = r.read(1024..2048).await?;
```

### Buffer Based IO

Since version 0.46, OpenDAL features a native `Buffer` struct that supports both contiguous and non-contiguous buffers. This update enhances IO efficiency by minimizing unnecessary byte copying and enabling vectored IO.

OpenDAL's `Reader` will return `Buffer` and `Writer` will accept `Buffer` as input. Users who have implemented their own IO traits should update their code to use the new `Buffer` struct.

```rust
let r = op.reader("test.txt").await?;
// read returns `Buffer`
let buf: Buffer = r.read(1024..2048).await?;

let w = op.writer("test.txt").await?;

// Buffer can be created from continues bytes.
w.write("hello, world").await?;
// Buffer can also be created from non-continues bytes.
w.write(vec![Bytes::from("hello,"), Bytes::from("world!")]).await?;

// Make sure file has been written completely.
w.close().await?;
```

To enhance usability, we've integrated bridges into `bytes::Buf` and `bytes::BufMut`, allowing users to directly interact with the bytes API.

```rust
let r = op.reader("test.txt").await?;
let mut bs = vec![];
// read_into accepts bytes::BufMut
let buf: Buffer = r.read_into(&mut bs, 1024..2048).await?;

let w = op.writer("test.txt").await?;

// write_from accepts bytes::Buf
w.write_from("hello, world".as_bytes()).await?;

// Make sure file has been written completely.
w.close().await?;
```

### Bridge API

OpenDAL's `Reader` and `Writer` previously implemented APIs such as `AsyncRead` and `AsyncWrite` directly. This design was not user-friendly, as it could lead to unexpected costs that users were unaware of in advance.

Since v0.46, OpenDAL provides bridge APIs for `Reader` and `Writer` instead.

```rust
let r = op.reader("test.txt").await?;

// Convert into futures AsyncRead + AsyncSeek.
let reader = r.into_futures_async_read(1024..2048);
// Convert into futures bytes stream.
let stream = r.into_bytes_stream(1024..2048);

let w = op.writer("test.txt").await?;

// Convert into futures AsyncWrite
let writer = w.into_futures_async_write();
// Convert into futures bytes sink;
let sink = w.into_bytes_sink();
```

## Raw API

### Async in IO trait

Since version 0.46, OpenDAL has adopted Rust's native [`async_in_trait`](https://blog.rust-lang.org/2023/12/21/async-fn-rpit-in-traits.html) for our core IO traits, including `oio::Read`, `oio::Write`, and `oio::List`.

This update eliminates the need for manually written, poll-based state machines and simplifies the codebase. Consequently, OpenDAL now requires Rust version 1.75.0 or later.

Users who have implemented their own IO traits should update their code to use the new async trait syntax.

# Upgrade to v0.45

## Public API

### BlockingLayer is not enabled by default

To further enhance the optionality of `tokio`, we have introduced a new feature called `layers-blocking`. The default usage of the blocking layer has been disabled. To utilize the `BlockingLayer`, please enable the `layers-blocking` feature.

### TimeoutLayer deprecated `with_speed`

The `with_speed` API has been deprecated. Please use `with_io_timeout` instead.

## Raw API

No raw API changes.

# Upgrade to v0.44

## Public API

### Moka Service Configuration

- The `thread_pool_enabled` option has been removed.

### List Prefix Supported

After [RFC: List Prefix](https://github.com/apache/opendal/pull/3243) landed, we have changed the behavior of `list` a path without `/`. OpenDAL used to return `NotADirectory` error, but now we will return the list of entries that start with given prefix instead.

# Upgrade to v0.43

## Public API

### List Recursive

After [RFC-3526: List Recursive](https://github.com/apache/opendal/pull/3526) landed, we have changed the `list` API to accept `recursive` instead of `delimiter`:

Users will need to change the following usage:

- `op.list_with(path).delimiter("")` -> `op.list_with(path).recursive(true)`
- `op.list_with(path).delimiter("/")` -> `op.list_with(path).recursive(false)`

`delimiter` other than `""` and `"/"` is not supported anymore.

### Stat a dir path

After [RFC: List Prefix](https://github.com/apache/opendal/pull/3243) landed, we have changed the behavior of `stat` a dir path:

Here are the behavior list:

| Case                   | Path            | Result                                     |
| ---------------------- | --------------- | ------------------------------------------ |
| stat existing dir      | `abc/`          | Metadata with dir mode                     |
| stat existing file     | `abc/def_file`  | Metadata with file mode                    |
| stat dir without `/`   | `abc/def_dir`   | Error `NotFound` or metadata with dir mode |
| stat file with `/`     | `abc/def_file/` | Error `NotFound`                           |
| stat not existing path | `xyz`           | Error `NotFound`                           |

Services like s3, azblob can handle `stat("abc/")` correctly by check if there are objects with prefix `abc/`.

## Raw API

### Lister Align

We changed our internal `lister` implementation to align with the `list` public API for better performance and readability.

- trait `Page` => `List`
- struct `Pager` => `Lister`
- trait `BlockingPage` => `BlockingList`
- struct `BlockingPager` => `BlockingLister`

Every call to `next` will return an entry instead a page of entries. Also, we changed our async list api into poll based instead of `async_trait`.

# Upgrade to v0.42

## Public API

### MSRV Changed

OpenDAL bumps it's MSRV to 1.67.0.

### S3 Service Configuration

- The `enable_exact_buf_write` option has been deprecated and is superseded by `BufferedWriter`, introduced in version 0.40.

### Oss Service Configuration

- The `write_min_size` option has been deprecated and replaced by `BufferedWriter`, also introduced in version 0.40.
- A new setting, `allow_anonymous`, has been added. Since v0.41, OSS will now return an error if credential loading fails. Enabling `allow_anonymous` to fallback to request without credentials.

### Ghac Service Configuration

- The `enable_create_simulation` option has been removed. We add this option to allow ghac simulate create empty file, but it could result in unexpected behavior when users create a file with content length `1`. So we remove it.

### Wasabi Service Removed

`wasabi` service native support has been removed. Users who want to access wasabi can use our `s3` service instead.

# Upgrade to v0.41

There is no public API and raw API changes.

# Upgrade to v0.40

## Public API

### RFC-2578 Merge Append Into Write

[RFC-2758](https://github.com/apache/opendal/pull/2758) merges `append` into `write` and removes `append` API.

- For writing a file at once, please use `op.write()` for convenience.
- For appending a file, please use `op.write_with().append(true)` instead of `op.append()`.

The same rule applies to `writer()` and `writer_with()`.

### RFC-2774 Lister API

[RFC-2774](https://github.com/apache/opendal/pull/2774) proposes a new `lister` API to replace current `list` and `scan`. And we add a new API `list` to return entries directly.

- For listing a directory at once, please use `list()` for convenience.
- For listing a directory recursively, please use `list_with().delimiter("")` or `lister_with().delimiter("")` instead of `scan()`.
- For listing in streaming, please use `lister()` or `lister_with()` instead.

### RFC-2779 List With Metakey

[RFC-2779](https://github.com/apache/opendal/pull/2779) proposes a new `op.list_with().metakey()` API to allow list with metakey and removes `op.metadata(&entry)` API.

Please use `op.list_with().metakey()` instead of `op.metadata(&entry)`, for example:

```rust
// Before
let entries: Vec<Entry> = op.list("dir/").await?;
for entry in entries {
  let meta = op.metadata(&entry, Metakey::ContentLength | Metakey::ContentType).await?;
  println!("{} {}", entry.name(), entry.metadata().content_length());
}

// After
let entries: Vec<Entry> = op
  .list_with("dir/")
  .metakey(Metakey::ContentLength | Metakey::ContentType).await?;
for entry in entries {
  println!("{} {}", entry.name(), entry.metadata().content_length());
}
```

### RFC-2852: Native Capability

[RFC-2852](https://github.com/apache/opendal/pull/2852) proposes new `native_capability` and `full_capability` API to allow users to check if the underlying service supports a capability natively.

- `native_capability` returns `true` if the capability is supported natively.
- `full_capability` returns `true` if the capability is supported, maybe via a layer.

Most of time, you can use `full_capability` to replace `capability` call. But to check if the capability is supported natively for better performance design, please use `native_capability` instead.

### Buffered Writer

OpenDAL v0.40 added buffered writer support!

Users don't need to specify the `content_length()` for writer anymore!

```diff
- let mut w = op.writer_with("path/to/file").content_length(1024).await?;
+ let mut w = op.writer_with("path/to/file").await?;
```

Users can specify the `buffer()` to control the size we call underlying storage:

```rust
let mut w = op.writer_with("path/to/file").buffer(8 * 1024 * 1024).await?;
```

If buffer is not specified, we will call underlying storage everytime we call `write`. Otherwise, we will make sure to call underlying storage when buffer is full or `close` is called.

### RangeRead and RangeReader

OpenDAL v0.40 removed the origin `range_read` and `range_reader` interfaces, please use `read_with().range()` or `reader_with().range()`.

```diff
- op.range_read(path, range_start..range_end).await?;
+ op.read_with(path).range(range_start..range_end).await?;
```

```diff
- let reader = op.range_reader(path, range_start..range_end).await?;
+ let reader = op.reader_with(path).range(range_start..range_end).await?;
```

## Raw API

### RFC-3017 Remove Write Copy From

[RFC-3017](https://github.com/apache/opendal/pull/3017) removes `copy_from` API from the `oio::Write` trait. Users who implements services and layers by hand should remove this API.

# Upgrade to v0.39

## Public API

### Service S3 Role Arn Behavior

In PR #2687, OpenDAL changed the behavior when `role_arn` has been specified.

OpenDAL used to override role_arn simply. But since this version, OpenDAL will make sure to use assume_role with specified `role_arn` and `external_id` (if supplied).

### RetryLayer supports RetryInterceptor

In PR #2666, `RetryLayer` supports `RetryInterceptor`. To implement this change, `RetryLayer` changed it's in-memory layout by adding a new generic parameter `I` to `RetryLayer<I>`.

Users who stores `RetryLayer` in struct or enum will need to change the type if they don't want to use default behavior.

## Raw API

In PR #2698, OpenDAL re-org the internal structure of `opendal::raw::oio` and changed some APIs name.

# Upgrade to v0.38

There are no public API changes.

## Raw API

OpenDAL add the `Write::sink` API to enable streaming writing. This is a breaking change for users who depend on the raw API.

For a quick fix, users who have implemented `opendal::raw::oio::Write` can return an `Unsupported` error for `Write::sink()`.

More details could be found at [RFC: Writer `sink` API](https://github.com/apache/opendal/pull/2083).

# Upgrade to v0.37

In v0.37.0, OpenDAL bump the version of `reqsign` to v0.13.0.

There are no public API and raw API changes.

# Upgrade to v0.36

## Public API

In v0.36, OpenDAL improving the `xxx_with` API by allow it to be called in chain:

After this change, all `xxx_with` alike call will be changed from

```rust
let bs = op.read_with(
  "path/to/file",
  OpRead::new()
    .with_range(0..=1024)
    .with_if_match("<etag>")
    .with_if_none_match("<etag>")
    .with_override_cache_control("<cache_control>")
    .with_override_content_disposition("<content_disposition>")
  ).await?;
```

to

```rust
let bs = op.read_with("path/to/file")
  .range(0..=1024)
  .if_match("<etag>")
  .if_none_match("<etag>")
  .override_cache_control("<cache_control>")
  .override_content_disposition("<content_disposition>")
  .await?;
```

For blocking API calls, we will need a `call()` at the end:

```rust
let bs = bop.read_with("path/to/file")
  .range(0..=1024)
  .if_match("<etag>")
  .if_none_match("<etag>")
  .override_cache_control("<cache_control>")
  .override_content_disposition("<content_disposition>")
  .call()?;
```

Along with this change, users don't need to call `OpXxx` anymore so we moved it to `raw` API.

More details could be found at [RFC: Chain Based Operator API](https://github.com/apache/opendal/pull/2299).

## Raw API

Migrated `opendal::ops` to `opendal::raw::ops`.

# Upgrade to v0.35

## Public API

- OpenDAL removes rarely used `Operator::from_env` and `Operator::from_iter` APIs
  - Users can use `Operator::via_map` instead.

## Raw API

- OpenDAL adds `append` support with could break existing layers. Please make sure `append` requests have been forward correctly.
- After the merging of `scan` and `list`, OpenDAL removes the `scan` from raw API. Please use `list_without_delimiter` instead.

# Upgrade to v0.34

## Public API

- OpenDAL raises it's MSRV to 1.65 for dependencies changes
- `OperatorInfo::can_scan` has been removed, to check if underlying services support scan a dir natively, please use `Capability::list_without_delimiter` instead.

## Raw API

### Merged `scan` into `list`

After `Capability` introduced, we have added `delimiter` in `OpList`. Users can specify the delimiter to `""` or `"/"` to control the list behavior.

Along with this change, `Operator::scan()` becomes a short alias of `Operator::list_with(OpList::new().with_delimiter(""))`.

### Typed Kv Adapter

In v0.34, OpenDAL adds a typed kv adapter for zero-copy read and write. If you are implemented kv adapter for a rust in-memory data struct, please consider migrate.

# Upgrade to v0.33

## Public API

OpenDAL 0.33 has redesigned the `Writer` API, replacing all instances of `writer.append()` with `writer.write()`. For more information, please refer to [`Writer`](crate::Writer).

## Raw API

In addition to the redesign of the `Writer` API, we have removed `append` from `oio::Write`. Therefore, users who implement services and layers should also remove it.

After v0.33 landing, services should handle `OpWrite::content_length` correctly by following these guidelines:

- If the writer does not support uploading unsized data, return a response of `NotSupported` if content length is `None`.
- Otherwise, continue writing data until either `close` or `abort` has been called.

Furthermore, OpenDAL 0.33 introduces a new concept called `Capability` which replaces `AccessorCapability`. Services must adapt to this change.

# Upgrade to v0.32

OpenDAL 0.32 doesn't have much breaking changes.

We changed `Accessor::create` into `Accessor::create_dir`. Only users who implement `Layer` need to change.

# Upgrade to v0.31

In version v0.31 of OpenDAL, we made some internal refactoring to improve its compatibility with the ecosystem.

## MSRV Bump

We increased the MSRV to 1.64 from v0.31 onwards. Although it is still possible to build OpenDAL under older rustc versions, we cannot guarantee that any issues related to them will be fixed.

## Accept `std::time::Duration` instead

Previously, OpenDAL accepted `time::Duration` as input for `presign_xxx`. However, since v0.31, we have changed this to accept `std::time::Duration` so that users do not need to depend on `time`. Internally, we migrated from `time` to `chrono` for better integration with other parts of the ecosystem.

## `disable_ec2_metadata` for services s3

We have added a new configuration option called `disable_ec2_metadata` for the S3 service in response to a mistake where it was mixed up with another option called `disable_config_load`. Users who want to disable loading credentials from EC2 metadata should set this option instead.

## Services Feature Flag

Starting from v0.31, all services in OpenDAL are split into different feature flags. To enable only S3 support, use the following TOML configuration:

```toml
opendal = {
    version = "0.31",
    default-features = false,
    features = ["services-s3"]
}
```

# Upgrade to v0.30

In version 0.30, we made significant breaking changes by removing objects. Our goal in doing so was to provide our users with APIs that are easier to understand and maintain.

More details could be found at [RFC: Remove Object Concept](https://github.com/apache/opendal/pull/1477).

To upgrade to OpenDAL v0.30, users need to make the following changes:

- regex replace `object\((.*)\).reader\(\)` to `reader($1)`
  - replace the function on your case, it's recommended to do it one by one
- rename `ObjectMetakey` => `Metakey`
- rename `ObjectMode` => `EntryMode`
- replace `ErrorKind::ObjectXxx` to `ErrorKind::Xxx`
- rename `AccessorMetadata` => `AccessorInfo`
- rename `ObjectMetadata` => `Metadata`
- replace `operator.metadata()` => `operator.info()`

# Upgrade to v0.29

In v0.29, we introduced [Object Writer](https://github.com/apache/opendal/pull/1420) to replace existing Multipart related APIs.

Users can now append multiparts bytes into object via:

```rust
let mut w = o.writer().await?;
w.write(bs1).await?;
w.write(bs2).await?;
w.close()
```

Along with this change, we cleaned up a lot of internal structs and traits. Users who used to depend on `opendal::raw::io::{input,output}` should use `opendal::raw::oio` instead.

Also, decompress related feature also removed. Users can use `async-compression` with `ObjectReader` directly.

# Upgrade to v0.28

In v0.28, we introduced [Query Based Metadata](https://github.com/apache/opendal/pull/1398). Users can query cached metadata with `ObjectMetakey` to make sure that OpenDAL always makes the best decision.

```diff
- pub async fn metadata(&self) -> Result<ObjectMetadata>;
+ pub async fn metadata(
+        &self,
+        flags: impl Into<FlagSet<ObjectMetakey>>,
+    ) -> Result<Arc<ObjectMetadata>>;
```

Please visit `Object::metadata()`'s example for more details.

# Upgrade to v0.27

In v0.27, we refactored our `list` related logic and added `scan` support. So make `Pager` and `BlockingPager` associated types in `Accessor` too!

```diff
pub trait Accessor: Send + Sync + Debug + Unpin + 'static {
    type Reader: output::Read;
    type BlockingReader: output::BlockingRead;
+    type Pager: output::Page;
+    type BlockingPager: output::BlockingPage;
}
```

## User defined layers

Due to this change, all layers implementation should be changed. If there is not changed over pager, they can be changed like the following:

```diff
impl<A: Accessor> LayeredAccessor for MyAccessor<A> {
    type Inner = A;
    type Reader = MyReader<A::Reader>;
    type BlockingReader = MyReader<A::BlockingReader>;
+    type Pager = A::Pager;
+    type BlockingPager = A::BlockingPager;

+    async fn list(&self, path: &str, args: OpList) -> Result<(RpList, Self::Pager)> {
+        self.inner.list(path, args).await
+    }

+    async fn scan(&self, path: &str, args: OpScan) -> Result<(RpScan, Self::Pager)> {
+        self.inner.scan(path, args).await
+    }

+    fn blocking_list(&self, path: &str, args: OpList) -> Result<(RpList, Self::BlockingPager)> {
+        self.inner.blocking_list(path, args)
+    }

+    fn blocking_scan(&self, path: &str, args: OpScan) -> Result<(RpScan, Self::BlockingPager)> {
+        self.inner.blocking_scan(path, args)
+    }
}
```

## Usage of ops

To reduce the understanding overhead, we move all `OpXxx` into `opendal::ops` now. User may need to change:

```diff
- use opendal::OpWrite;
+ use opendal::ops::OpWrite;
```

## Usage of RetryLayer

`backon` is the implementation detail of our `RetryLayer`, so we hide it from our public API. Users of `RetryLayer` need to change the code like:

```diff
- RetryLayer::new(backon::ExponentialBackoff::default())
+ RetryLayer::new()
```

# Upgrade to v0.26

In v0.26 we have replaced all internal dynamic dispatch usage with static dispatch. With this change, we can ensure that all operations performed inside OpenDAL are zero cost.

Due to this change, we had to refactor the logic of `Operator`'s init logic. In v0.26, we added `opendal::Builder` trait and a generic operator build step. The public `Operator::new` API now returns a complete operator directly:

```diff
- let op = Operator::new(builder.build()?);
+ let op = Operator::new(builder)?;
```

No `finish()` call is required.

## Accessor

In v0.26, `Accessor` has been changed into trait with associated types.

All services need to declare the types returned as `Reader` or `BlockingReader`:

```rust
pub trait Accessor: Send + Sync + Debug + Unpin + 'static {
    type Reader: output::Read;
    type BlockingReader: output::BlockingRead;
}
```

If your service doesn't support `read` or `blocking_read`, we can use `()` to represent a dummy reader:

```rust
impl Accessor for MyDummyAccessor {
    type Reader = ();
    type BlockingReader = ();
}
```

## Layer

As described before, OpenDAL prefer to use static dispatch. Layers are required to implement the new `Layer` and `LayeredAccessor` trait:

```rust
pub trait Layer<A: Accessor> {
    type LayeredAccessor: Accessor;

    fn layer(&self, inner: A) -> Self::LayeredAccessor;
}

#[async_trait]
pub trait LayeredAccessor: Send + Sync + Debug + Unpin + 'static {
    type Inner: Accessor;
    type Reader: output::Read;
    type BlockingReader: output::BlockingRead;
}
```

`LayeredAccessor` is a wrapper of `Accessor` with the typed `Innder`. All methods that not implemented will be forward to inner instead.

## Builder

Since v0.26, we implement `opendal::Builder` for all services, and services' mod will not be exported.

```diff
- use opendal::services::s3::Builder;
+ use opendal::services::S3;
```

## Conclusion

Sorry again for the big changes in this release. It's a big step for OpenDAL to work in more critical systems.

# Upgrade to v0.25

In v0.25, we bring the same feature sets from `ObjectReader` to `BlockingObjectReader`.

Due to this change, all code that depends on `BlockingBytesReader` should be refactored.

- `BlockingBytesReader` => `input::BlockingReader`
- `BlockingOutputBytesReader` => `output::BlockingReader`

Most changes only happen inside. Users not using `opendal::raw::*` will not be affected.

Apart from this change, we refactored s3 credential loading logic. After this change, we can disable the config load instead of the credential methods.

- `builder.disable_credential_loader` => `builder.disable_config_load`

# Upgrade to v0.24

In v0.24, we made a big refactor on our internal IO-related traits. In this version, we split our IO traits into `input` and `output` versions:

Take `Reader` as an example:

`input::Reader` is the user input reader, which only requires `futures::AsyncRead + Send`.

`output::Reader` is the reader returned by `OpenDAL`, which implements `futures::AsyncRead`, `futures::AsyncSeek`, and `futures::Stream<Item=io::Result<Bytes>>`. Besides, `output::Reader` also implements `Send + Sync`, which makes it useful for users.

Due to this change, all code that depends on `BytesReader` should be refactored.

- `BytesReader` => `input::Reader`
- `OutputBytesReader` => `output::Reader`

Thanks to the change of IO trait split, we make `ObjectReader` implements all needed traits:

- `futures::AsyncRead`
- `futures::AsyncSeek`
- `futures::Stream<Item=io::Result<Bytes>>`

Thus, we removed the `seekable_reader` API. They can be replaced by `range_reader`:

- `o.seekable_reader` => `o.range_reader`

Most changes only happen inside. Users not using `opendal::raw::*` will not be affected.

Sorry for the inconvenience. I think those changes are required and make OpenDAL better! Welcome any comments at [Discussion](https://github.com/apache/opendal/discussions).

# Upgrade to v0.21

v0.21 is an internal refactor version of OpenDAL. In this version, we refactored our error handling and our `Accessor` APIs. Thanks to those internal changes, we added an object-level metadata cache, making it nearly zero cost to reuse existing metadata continuously.

Let's start with our errors.

## Error Handling

As described in [RFC-0977: Refactor Error](https://github.com/apache/opendal/pull/977), we refactor opendal error by a new error
called [`opendal::Error`](https://opendal.apache.org/docs/rust/opendal/struct.Error.html).

This change will affect all APIs that are used to return `io::Error`.

To migrate this, please replace `std::io::Error` with `opendal::Error`:

```diff
- use std::io::Result;
+ use opendal::Result;
```

And the following error kinds should be updated:

- `std::io::ErrorKind::NotFound` => `opendal::ErrorKind::ObjectNotFound`
- `std::io::ErrorKind::PermissionDenied` => `opendal::ErrorKind::ObjectPermissionDenied`

And since v0.21, we will return errors `ObjectIsADirectory` and `ObjectNotADirectory` instead of `anyhow::Error`.

## Accessor API

In v0.21, we refactor the whole `Accessor`'s API:

```diff
- async fn write(&self, path: &str, args: OpWrite, r: BytesReader) -> Result<u64>
+ async fn write(&self, path: &str, args: OpWrite, r: BytesReader) -> Result<RpWrite>
```

Since v0.21, we will return a reply struct for different operations called `RpWrite` instead of an exact type. We can split OpenDAL's public API and raw API with this change.

## ObjectList and Page

Since v0.21, `Accessor` will return `Pager` for `List`:

```diff
- async fn list(&self, path: &str, args: OpList) -> Result<ObjectStreamer>
+ async fn list(&self, path: &str, args: OpList) -> Result<(RpList, output::Pager)>
```

And `Object` will return an `ObjectLister` which is built upon `Page`:

```rust
pub async fn list(&self) -> Result<ObjectLister> { ... }
```

`ObjectLister` can be used as an object stream as before. It also provides the function `next_page` to get the underlying pages directly:

```rust
impl ObjectLister {
    pub async fn next_page(&mut self) -> Result<Option<Vec<Object>>>;
}
```

## Code Layout

Since v0.21, we have categorized all APIs into `public` and `raw`.

Public APIs are exposed under `opendal::Xxx`; they are user-face APIs that are easy to use and understand.

Raw APIs are exposed under `opendal::raw::Xxx`; they are implementation details for underlying services and layers.

Please replace all usage of `opendal::io_util::*` and `opendal::http_util::*` to `opendal::raw::*` instead.

With this change, new users of OpenDAL maybe be it easier to get started.

## Summary

Sorry for introducing too much breaking change in a single version. This version can be a solid version for preparing OpenDAL v1.0.

# Upgrade to v0.20

v0.20 is a big release that we introduce a lot of performance related changes.

To make the best of information from `read` operation, we propose and implemented [RFC-0926: Object Reader](https://github.com/apache/opendal/pull/926). By this RFC, we can fetch content length from `ObjectReader` now!

```rust
pub struct ObjectReader {
    inner: BytesReader
    meta: ObjectMetadata,
}

impl ObjectReader {
    pub fn content_length(&self) -> u64 {}
    pub fn last_modified(&self) -> Option<OffsetDateTime> {}
    pub fn etag(&self) -> Option<String> {}
}
```

To make this happen, we changed our `Accessor` API:

```diff
- async fn read(&self, path: &str, args: OpRead) -> Result<BytesReader> {}
+ async fn read(&self, path: &str, args: OpRead) -> Result<ObjectReader> {}
```

All layers should be updated to meet this change. Also, it's required to return `content_length` while building `ObjectReader`. Please make sure the returning `ObjectMetadata` is used correctly.

# Upgrade to v0.19

OpenDAL deprecate some features:

- `serde`: We will enable it by default.
- `layers-retry`: We will enable retry support by default.
- `layers-metadata-cache`: We will enable it by default.

Deprecated types like `DirEntry` has been removed.

# Upgrade to v0.18

OpenDAL v0.18 introduces the following breaking changes:

- Deprecated feature flag `services-http` has been removed.
- All `DirXxx` items have been renamed to `ObjectXxx` to make them more consistent.
  - `DirEntry` -> `Entry`
  - `DirStream` -> `ObjectStream`
  - `DirStreamer` -> `ObjectStream`
  - `DirIterate` -> `ObjectIterate`
  - `DirIterator` -> `ObjectIterator`

Besides, we also make a big change to our `Entry` API. Since v0.18, we can fully reuse the metadata that fetched during `list`. Take `entry.content_length()` for example:

- If `content_length` is already known, we will return directly.
- If not, we will check if the object entry is `complete`:
  - If `complete`, the entry already fetched all metadata that it could have, return directly.
  - If not, we will send a `stat` call to get the `metadata` and refresh our cache.

This change means:

- All API like `content_length` will be changed into async functions.
- `metadata` and `blocking_metadata` will not return errors anymore.
- To retrieve the latest meta, please use `entry.into_object().metadata()` instead.

# Upgrade to v0.17

OpenDAL v0.17 refactor the `Accessor` to make space for future features.

We move `path String` out of the `OpXxx` to function args so that we don't need to clone twice.

```diff
- async fn read(&self, args: OpRead) -> Result<BytesReader>
+ async fn read(&self, path: &str, args: OpRead) -> Result<BytesReader>
```

For more information about this change, please refer to [RFC-0661: Path In Accessor](https://github.com/apache/opendal/pull/661).

And since OpenDAL v0.17, we will use `rustls` as default tls engine for our underlying http client. Since this release, we will not depend on `openssl` anymore.

# Upgrade to v0.16

OpenDAL v0.16 refactor the internal implementation of `http` service. Since v0.16, http service can be used directly without enabling `services-http` feature. Accompany by these changes, http service has the following breaking changes:

- `services-http` feature has been deprecated. Enabling `services-http` is a no-op now.
- http service is read only services and can't be used to `list` or `write`.

OpenDAL introduces a new layer `ImmutableIndexLayer` that can add `list` capability for services:

```rust
use opendal::layers::ImmutableIndexLayer;
use opendal::Operator;
use opendal::Scheme;

async fn main() {
    let mut iil = ImmutableIndexLayer::default();

    for i in ["file", "dir/", "dir/file", "dir_without_prefix/file"] {
        iil.insert(i.to_string())
    }

    let op = Operator::from_env(Scheme::Http)?.layer(iil);
}
```

For more information about this change, please refer to [RFC-0627: Split Capabilities](https://github.com/apache/opendal/pull/627).

# Upgrade to v0.14

OpenDAL v0.14 removed all deprecated APIs in previous versions, including:

- `Operator::with_backoff` in v0.13
- All services `Builder::finish()` in v0.12
- All services `Backend::build()` in v0.12

Please visit related version's upgrade guide for migration.

And in OpenDAL v0.14, we introduce a break change for `write` operations.

```diff
pub trait Accessor {
    - async fn write(&self, args: &OpWrite) -> Result<BytesWriter> {}
    + async fn write(&self, args: &OpWrite, r: BytesReader) -> Result<u64> {}
}
```

The following APIs have affected by this change:

- `Object::write` now accept `impl Into<Vec<u8>>` instead of `AsRef<&[u8]>`
- `Object::writer` has been removed.
- `Object::write_from` has been added to support write from a reader.
- All layers should be refactored to adapt new `Accessor` trait.

For more information about this change, please refer to [RFC-0554: Write Refactor](https://github.com/apache/opendal/pull/554).

# Upgrade to v0.13

OpenDAL deprecate `Operator::with_backoff` since v0.13.

Please use [`RetryLayer`](https://opendal.apache.org/docs/rust/opendal/layers/struct.RetryLayer.html) instead:

```rust
use anyhow::Result;
use backon::ExponentialBackoff;
use opendal::layers::RetryLayer;
use opendal::Operator;
use opendal::Scheme;

let _ = Operator::from_env(Scheme::Fs)
    .expect("must init")
    .layer(RetryLayer::new(ExponentialBackoff::default()));
```

# Upgrade to v0.12

OpenDAL introduces breaking changes for services initiation.

Since v0.12, `Operator::new` will accept `impl Accessor + 'static` instead of `Arc<dyn Accessor>`:

```rust
impl Operator {
    pub fn new(accessor: impl Accessor + 'static) -> Self { .. }
}
```

Every service's `Builder` now have a `build()` API which can be run without async:

```rust
let mut builder = fs::Builder::default();
let op: Operator = Operator::new(builder.build()?);
```

Along with these changes, `Operator::from_iter` and `Operator::from_env` now is a blocking API too.

For more information about this change, please refer to [RFC-0501: New Builder](https://github.com/apache/opendal/pull/501).

The following APIs have been deprecated:

- All services `Builder::finish()` (replaced by `Builder::build()`)
- All services `Backend::build()` (replace by `Builder::default()`)

The following APIs have been removed:

- public struct `Metadata` (deprecated in v0.8, replaced by `ObjectMetadata`)

# Upgrade to v0.8

OpenDAL introduces a breaking change of `list` related operations in v0.8.

Since v0.8, `list` will return `DirStreamer` instead:

```rust
pub trait Accessor: Send + Sync + Debug {
    async fn list(&self, args: &OpList) -> Result<DirStreamer> {}
}
```

`DirStreamer` streams `DirEntry` which carries `ObjectMode`, so that we don't need an extra call to get object mode:

```rust
impl DirEntry {
    pub fn mode(&self) -> ObjectMode {
        self.mode
    }
}
```

And `DirEntry` can be converted into `Object` without overhead:

```rust
let o: Object = de.into()
```

Since `v0.8`, `opendal::Metadata` has been deprecated by `opendal::ObjectMetadata`.

# Upgrade to v0.7

OpenDAL introduces a breaking change of `decompress_read` related in v0.7.

Since v0.7, `decompress_read` and `decompress_reader` will return `Ok(None)` while OpenDAL can't detect the correct compress algorithm.

```rust
impl Object {
    pub async fn decompress_read(&self) -> Result<Option<Vec<u8>>> {}
    pub async fn decompress_reader(&self) -> Result<Option<impl BytesRead>> {}
}
```

So users should match and check the `None` case:

```rust
let bs = o.decompress_read().await?.expect("must have valid compress algorithm");
```

# Upgrade to v0.4

OpenDAL introduces many breaking changes in v0.4.

## Object::reader() is not `AsyncSeek` anymore

Since v0.4, `Object::reader()` will return `impl BytesRead` instead of `Reader` that implements `AsyncRead` and `AsyncSeek`. Users who want `AsyncSeek` please wrapped with `opendal::io_util::seekable_read`:

```rust
use opendal::io_util::seekable_read;

let o = op.object("test");
let mut r = seekable_read(&o, 10..);
r.seek(SeekFrom::Current(10)).await?;
let mut bs = vec![0;10];
r.read(&mut bs).await?;
```

## Use RangeBounds instead

Since v0.4, the following APIs will be removed.

- `Object::limited_reader(size: u64)`
- `Object::offset_reader(offset: u64)`
- `Object::range_reader(offset: u64, size: u64)`

Instead, OpenDAL is providing a more general `range_reader` powered by `RangeBounds`:

```rust
pub async fn range_reader(&self, range: impl RangeBounds<u64>) -> Result<impl BytesRead>
```

Users can use their familiar rust range syntax:

```rust
let r = o.range_reader(1024..2048).await?;
```

## Return io::Result instead

Since v0.4, all functions in OpenDAL will return `std::io::Result` instead.

Please check via `std::io::ErrorKind` directly:

```rust
use std::io::ErrorKind;

if let Err(e) = op.object("test_file").metadata().await {
    if e.kind() == ErrorKind::NotFound {
        println!("object not exist")
    }
}
```

## Removing Credential

Since v0.4, `Credential` has been removed, please use the API provided by `Builder` directly.

```rust
builder.access_key_id("access_key_id");
builder.secret_access_key("secret_access_key");
```

## Write returns `BytesWriter` instead

Since v0.4, `Accessor::write` will return a `BytesWriter` instead accepting a `BoxedAsyncReader`.

Along with this change, the old `Writer` has been replaced by a new set of write functions:

```rust
pub async fn write(&self, bs: impl AsRef<[u8]>) -> Result<()> {}
pub async fn writer(&self, size: u64) -> Result<impl BytesWrite> {}
```

Users can write into an object more easily:

```rust
let _ = op.object("path/to/file").write("Hello, World!").await?;
```

## `io_util` replaces `readers`

Since v0.4, mod `io_util` will replace `readers`. In `io_utils`, OpenDAL provides helpful functions like:

- `into_reader`: Convert `BytesStream` into `BytesRead`
- `into_sink`: Convert `BytesWrite` into `BytesSink`
- `into_stream`: Convert `BytesRead` into `BytesStream`
- `into_writer`: Convert `BytesSink` into `BytesWrite`
- `observe_read`: Add callback for `BytesReader`
- `observe_write`: Add callback for `BytesWrite`

## New type alias

For better naming, types that OpenDAL returns have been renamed:

- `AsyncRead + Unpin + Send` => `BytesRead`
- `BoxedAsyncReader` => `BytesReader`
- `AsyncWrite + Unpin + Send` => `BytesWrite`
- `BoxedAsyncWriter` => `BytesWriter`
- `ObjectStream` => `ObjectStreamer`
