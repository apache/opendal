- Proposal Name: `compact_capability_hints_and_simulation_boundaries`
- Start Date: 2026-12-03
- RFC PR: [apache/opendal#9605](https://github.com/apache/opendal/pull/9605)
- Tracking Issues: [apache/opendal#9541](https://github.com/apache/opendal/issues/9541), [apache/opendal#9352](https://github.com/apache/opendal/issues/9352), [apache/opendal#9264](https://github.com/apache/opendal/issues/9264)
- Supersedes: `create_dir` simulation section of [RFC-6678: SimulateLayer](6678_simulate_layer.md)

# Summary

This RFC separates strict storage contracts from behavioral hints by introducing a public opaque `Hints` type alongside an opaque, bitset-backed `Capability` type with 64-bit limits. It removes 17 best-effort hint flags from `Capability`, eliminates all implicit directory probing in `SimulateLayer` (returning `create_dir` to services and driving `stat("dir/")` simulation explicitly via `Hints::dir_stat`), unifies pre-dispatch option validation into `raw::ops` while removing `CapabilityCheckLayer`, and upgrades the C ABI capability snapshot to an explicit-capacity, fixed-width layout (ABI v2).

Rust callers, service and layer authors, and all language bindings gain a clean 1:1 rule between contract options and `Capability`, zero false negatives on best-effort headers, leak-proof domain masking across layers, an explicit non-heuristic `SimulateLayer`, and forward-compatible FFI snapshots.

# Motivation

In the `v0.60` development cycle, OpenDAL refactored operator composition (RFC #7740), compacted `Metadata` and `Op*` arguments (#8194, #8196), and consolidated core option validation into `raw::ops` (#8898). `Capability` remains the last flat, all-public struct from the prior architecture, and four structural failures have surfaced at once:

1. **Flat public struct lock-in and ABI growth (#9264, #9352, #9353):** `Capability` grew from 57 to 98 public fields in one cycle (152 bytes on 64-bit, with `Option<usize>` limits requiring `cfg!(target_pointer_width = "64")` workarounds on 5 GiB S3 limits). Because service crates construct `Capability { ..Default::default() }` across crate boundaries, Rust forbids `#[non_exhaustive]`. Layers such as `RouteLayer`, `FoyerLayer`, and `ImmutableIndexLayer` must clear 10–15 individual fields manually, and C/Go/Zig bindings face a choice between an ever-growing field-by-field struct or 98 FFI calls.
2. **Conflation of strict contracts with best-effort hints:** 17 flags in `Capability` describe best-effort HTTP presentation headers (`write_with_content_type`, `compose_with_*`, `{stat,read}_with_override_*`), pagination hints (`list_with_limit`), or backend-specific header quirks (`read_with_checksum`, set only by `s3` even though GCS/AzBlob/OSS/COS/B2 return checksums natively). Because core never rejects these options, 16 services silently send write presentation headers across 28 call sites while declaring `false`, causing `MimeGuessLayer` to fail silently on 10 services (including `webdav`, `vercel-blob`, `azfile`, `gdrive`, and `onedrive`).
3. **Implicit probing in `SimulateLayer` (#9443, #9541):** `SimulateLayer` infers `create_dir` from `list && write_can_empty` by issuing `srv.write(ctx, "dir/", OpWrite::default())`. Protocols where folders exist only while non-empty (`remotestorage`, `hf`, `lakefs`) reject `PUT dir/` with HTTP 400, forcing `remotestorage` to falsely advertise `write_can_empty = false`. Simultaneously, `SimulateLayer::simulate_stat` uses `!inner.capability().create_dir` as an implicit proxy for "needs `list(limit=1)`", hijacking native `stat("dir/")` in `remotestorage`, `hf` (repo mode), and `webdav` with `disable_create_dir = true`. Separately, `SimulateLayer` advertises `read_with_suffix = true` even when `stat` is unavailable, and `BufferStream` / `FuturesAsyncReader` bypass `with_read_with_suffix(false)`.
4. **Split-brain validation (`raw::ops` vs. `CapabilityCheckLayer`) and coupled `OpPresign` checks:** Pre-dispatch validation in `raw::ops` rejects unsupported presentation headers on `compose` while silently ignoring them on `write` unless `CapabilityCheckLayer` (which duplicates 17 checks from `raw::ops`) is mounted. All four `Operator::presign_*` entrypoints validate through non-presign `Op*::from_options` without checking `presign_*` base flags or rejecting non-presignable options (`append`, `expires`, `delete_with_recursive`, simulated suffix ranges).

# Guide-level explanation

## Two clear laws: `Capability` (contracts) vs. `Hints` (backend behavior)

OpenDAL draws one unambiguous line across all operations, options, and backends:

1. **`Capability` is for strict contracts and planning limits (1:1 symmetric with contract options).**
   - Every option whose absence causes core pre-dispatch validation to fail fast with `ErrorKind::Unsupported` has a 1:1 matching method on `Capability` (for example, `StatOptions::if_modified_since` ↔ `cap.stat_with_if_modified_since()`, `RestoreOptions::version` ↔ `cap.restore_with_version()`, `CopyOptions::content_type` ↔ `cap.copy_with_content_type()`).
   - Best-effort hints (`write`/`compose` HTTP presentation headers, `stat`/`read` `override_*` headers, read/stat `checksum(true)` hints, and `list` `limit`) remain on `Options` as always, are never rejected by core pre-dispatch validation (`Op*::check`), and do **not** appear on `Capability`. (A backend may still return `ErrorKind::Unsupported` only when attaching a query parameter would invalidate a protocol signature, such as `azblob` presigning with an existing SAS token.)
2. **`Hints` is a public opaque type for non-erroring backend and stack properties.**
   - Accessible via `op.info().hints()` (alongside `op.info().capability()`) and propagated explicitly through `raw::Service::hints(&self) -> Hints`.
   - Describes backend and composed-stack properties that never gate `Op*::check` `Unsupported` errors but inform layers, callers, and tests:
     - `hints.shared()` — independently constructed operators with the same configuration share backing storage (false for in-process caches and exclusive-lock embedded engines such as `memory`, `dashmap`, `moka`, `mini_moka`, `rocksdb`, `redb`, `sled`, `persy`, `cacache`, `sqlite`, and non-injected `foyer`);
     - `hints.file_and_dir_coexist()` — a file `a` and a directory prefix `a/b` can coexist in the same path space;
     - `hints.dir_stat()` — on this composed operator stack, `stat("dir/")` resolves existing directories (including implicit prefix directories when simulated) and returns `ErrorKind::NotFound` when absent.

## Querying `Capability` and `Hints` in Rust

All fields on `Capability` and `Hints` are private and read via methods:

```rust
let info = op.info();
let cap = info.capability();
let hints = info.hints();

if cap.write_can_multi() {
    let min = cap.write_multi_min_size(); // Option<u64>
    let max = cap.write_multi_max_size(); // Option<u64>
}

if cap.stat_with_if_match() {
    // Forward If-Match natively.
}

if cap.presign() {
    // Computed: presign_read() || presign_stat() || presign_write() || presign_delete().
}

if hints.shared() {
    // Rebuilding the operator from config/URI observes the same storage.
}

if hints.dir_stat() {
    // `stat("dir/")` works on this operator stack.
}
```

## Declaring and transforming in services and layers

Services construct `Capability` and `Hints` with `const fn` fluent setters:

```rust
// remoteStorage: truthful empty-file support, native folder stat, no directory creation.
fn capability(&self) -> Capability {
    Capability::new()
        .with_stat(true)
        .with_read(true)
        .with_read_with_suffix(true)
        .with_read_with_if_none_match(true)
        .with_write(true)
        .with_write_can_empty(true)
        .with_delete(true)
        .with_list(true)
}

fn hints(&self) -> Hints {
    Hints::new().with_shared(true).with_dir_stat(true)
}
```

Layers mask whole operation domains in one call and forward `hints()`:

```rust
// RouteLayer: no read_with_checksum cross-target intersection needed anymore.
fn capability(&self) -> Capability {
    self.inner
        .capability()
        .with_write_can_copy_from(false)
        .without_compose()
}

fn hints(&self) -> Hints {
    self.inner.hints()
}

// ImmutableIndexLayer: clear the inner list domain, then re-enable exactly what it implements.
fn capability(&self) -> Capability {
    self.inner
        .capability()
        .without_list()
        .with_list(true)
        .with_list_with_recursive(true)
        .with_list_with_start_after(true)
}
```

## Simplified `SimulateLayer`

- `SimulateLayer` **no longer simulates `create_dir`** (`with_create_dir` is removed). Flat object/KV services that accept trailing-`/` empty markers implement `Service::create_dir` directly and set `create_dir = true`; services whose protocols forbid trailing-`/` writes (`remotestorage`, `hf`, `lakefs`) set `create_dir = false` while independently advertising `write_can_empty = true` when supported.
- `SimulateLayer` **no longer guesses whether to simulate `stat("dir/")`**: it simulates unconditional `stat("dir/")` via `list(limit=1)` **if and only if** `self.config.stat_dir && !inner_hints.dir_stat() && inner_cap.stat() && inner_cap.list()`, and elevates `dir_stat` to `true` in its own `hints()`.
- `MimeGuessLayer` sets inferred `Content-Type` whenever the caller did not supply one, without gating on a removed capability flag—restoring MIME support across 10 previously under-declared services.

## Consistent option validation

`CapabilityCheckLayer` (Rust and Java) is removed. Default `Operator` dispatch enforces one rule everywhere:

- **Strict (`ErrorKind::Unsupported` before I/O, 1:1 with `Capability`):**
  - Conditional and version flags (`*_with_if_*`, `*_with_version`, `*_with_source_*`), `read_with_suffix` (when no `content_length_hint` is provided), `write_can_append`, `write_with_expires`, explicit `WriteChecksum` (`write_with_checksum`), `delete_with_recursive`, `list_with_{start_after,recursive,versions,deleted,glob}`, and existing `compose` / `restore` base gates.
  - **`user_metadata`** uniformly across `write`, `copy`, and `compose`.
  - **All three `copy` metadata replacement options** (`copy_with_user_metadata`, `copy_with_content_type`, `copy_with_content_language`), preserving the whole-metadata replacement and same-path copy contract in `core/core/src/docs/specs/metadata.md`.
  - **Presign validation:** dedicated `OpPresign` checks verify the matching `presign_*` base flag and reject non-presignable options (`append`, `expires`, `delete_with_recursive`, and simulated suffix ranges).
- **Best-effort / Hints (never rejected by core `Op*::check`, absent from `Capability`):**
  - New-object HTTP presentation headers on `write` and `compose` (`content_type`, `content_disposition`, `content_encoding`, `content_language`, `cache_control`) and response-override headers on `stat` and `read` (`override_*`).
  - Read/stat checksum request hint (`OpStat::checksum(true)`, `OpRead::checksum(true)`, per `specs/checksum.md`) and pagination hint `list_with_limit`.

## C and multi-language bindings (ABI v2)

C exposes a fixed-size 88-byte `opendal_capability` snapshot populated via an explicit capacity parameter so callers never pass uninitialized input state, plus a compact `uint64_t` hints snapshot:

```c
opendal_capability cap;
size_t required = opendal_operator_info_get_capability(info, &cap, sizeof(cap));
(void)required;

if (opendal_capability_has(&cap, OPENDAL_CAP_WRITE_CAN_MULTI)) {
    uint64_t min_size = cap.write_multi_min_size; // 0 when unset
}

uint64_t hints = opendal_operator_info_get_hints(info);
if (opendal_hints_has(hints, OPENDAL_HINT_SHARED)) {
    // Shared backing storage.
}
```

# Reference-level explanation

## 1. `Capability` representation, single manifest, and Rust API

### Internal layout and single source of truth

`Capability` in `core/core/src/types/capability.rs` becomes an opaque `Copy` struct:

```rust
#[derive(Copy, Clone, Default, PartialEq, Eq)]
pub struct Capability {
    bits: [u64; 4],
    limits: [u64; 6],
}
```

- **Size:** 80 bytes on all 32-bit and 64-bit targets (down from 152 bytes on 64-bit).
- **Single capability manifest:** A declarative macro/table inside `core/core/src/types/capability.rs` is the sole source of truth for every capability's canonical snake_case name, append-only stable bit index (`0..255`), domain membership, limit slot (`0..6`), doc comment, and derived status (`presign`). Both `opendal-core` and `dev/src/generate` (`capability.rs`, `c.rs`, `c/options.rs`, `capabilities_docs.rs`, and all binding templates) consume this manifest—eliminating struct-field AST scraping and preventing bit-index drift across Rust, C, Go, and other bindings.
- **10-year bit allocation:** 256 append-only indices partitioned into domain ranges (`STAT`, `READ`, `WRITE`, `DELETE`, `COPY`, `COMPOSE`, `RESTORE`, `RENAME`, `LIST`, `PRESIGN`, `DIR`). Currently 73 stored contract bits are allocated, leaving 180+ unused bit slots for future operations without changing struct size or ABI. Each multi-flag domain defines a `const [u64; 4]` mask used by `without_<domain>()` so future flags added to a domain are masked automatically; `DIR` holds only `create_dir` and is cleared via `with_create_dir(false)`.
- **Limits encoding:** Six `u64` slots (`write_multi_min_size`, `write_multi_max_size`, `write_total_max_size`, `copy_multi_min_size`, `copy_multi_max_size`, `delete_max_size`). `0` encodes `None` (unset); passing `Some(0)` normalizes to `None`. Getters return `Option<u64>`, eliminating 32-bit `usize` truncation on 5 GiB limits. Internal buffer allocation sites (such as `WriteContext` and `multipart_copy`) clamp `u64` limits to `usize::MAX` via `usize::try_from(v).unwrap_or(usize::MAX)` at the allocation boundary.
- **Field deltas relative to `origin/main` (98 -> 79 stored entries: 73 bools + 6 limits, plus computed `presign()`):**
  - **Removed (17 best-effort hint flags):**
    - `write_with_content_type`, `write_with_content_disposition`, `write_with_content_encoding`, `write_with_content_language`, `write_with_cache_control` (5)
    - `compose_with_content_type`, `compose_with_content_disposition`, `compose_with_content_encoding`, `compose_with_cache_control` (4)
    - `stat_with_override_content_type`, `stat_with_override_content_disposition`, `stat_with_override_cache_control` (3)
    - `read_with_override_content_type`, `read_with_override_content_disposition`, `read_with_override_cache_control` (3)
    - `list_with_limit` (1)
    - `read_with_checksum` (1)
  - **Moved to `Hints` (1):** `shared`.
  - **Changed to computed (1):** `presign()` computes `self.presign_read() || self.presign_stat() || self.presign_write() || self.presign_delete()` (no stored bit in `Capability`, while `OPENDAL_CAP_PRESIGN` is synthesized into exported FFI `flags[4]`).
  - **Retained with 1:1 symmetry (73 bools + 6 limits):** all base operation bits, all contract option bits (including `if_modified_since` / `if_unmodified_since`, `if_version_match` / `if_version_not_match`, `restore_with_version`, `compose_with_*` contract flags, `copy_with_{user_metadata,content_type,content_language}`, `write_can_{multi,empty,append,copy_from}`, `copy_can_multi`), and all six numeric limits.

### Public methods on `Capability`

- **Construction:** `pub const fn new() -> Self` (same as `Default::default()`).
- **Readers:** `pub const fn <name>(&self) -> bool`, `pub const fn presign(&self) -> bool`, and `pub const fn <limit>(&self) -> Option<u64>`.
- **Setters:** `pub const fn with_<name>(self, v: bool) -> Self` and `pub const fn with_<limit>(self, v: Option<u64>) -> Self` (`Some(0)` normalizes to `None`).
- **Domain masking helpers** (clear every flag in the domain AND clear that domain's associated limits; `with_<base>(false)` clears only that single flag, whereas `without_<domain>()` clears the entire domain):
  - `without_stat(self)`, `without_read(self)`, `without_write(self)` (also clears `write_*_size`), `without_delete(self)` (also clears `delete_max_size`), `without_copy(self)` (also clears `copy_multi_*_size`), `without_compose(self)`, `without_restore(self)`, `without_rename(self)`, `without_list(self)`, `without_presign(self)`.
  - Concrete layer usage: `RouteLayer` calls `cap.with_write_can_copy_from(false).without_compose()`; `FoyerLayer` calls `cap.with_write_can_copy_from(false).without_compose().without_restore()`; `ChecksumLayer` clears `with_write_can_copy_from(false)` when its write policy is active (and unconditionally attaches the read checksum hint without checking a capability flag); `ImmutableIndexLayer` calls `cap.without_list().with_list(true).with_list_with_recursive(true).with_list_with_start_after(true)`.
  - `Capability::intersect` is omitted because no workspace caller requires capability intersection.
- **`Debug` formatting:** Hand-implemented `Debug` formats only boolean flags set to `true` and limits set to `Some(v)`, keeping test assertion failures immediately diagnostic.
- **Raw FFI bridge (`opendal_core::raw`):** `Capability::to_raw_bits(&self) -> [u64; 4]` (synthesizing `OPENDAL_CAP_PRESIGN` at its manifest index) and `Capability::to_raw_limits(&self) -> [u64; 6]`.

### Serialization and `CapabilityOverrideLayer`

- **`Serialize`:** Flat map of canonical snake_case names: all boolean flags (including derived `presign`) as `bool`, and all six limits as `u64` or `null` (`None` always serializes as `null`).
- **`Deserialize`:** Defaults omitted boolean fields to `false` and omitted/`null` limits to `None`; ignores `presign` and unknown keys (including removed hint keys from older snapshots) for forward/backward tolerance.
- **`CapabilityOverrideLayer` (supporting both `Capability` and `Hints`):**
  - Keeps `CapabilityOverrideLayer::new(|cap| ...)` and adds `.with_hints(|hints| ...)` so callers and endpoints can override `Hints` (e.g., S3-compatible tree endpoints like SeaweedFS or Hierarchical Namespace GCS buckets overriding `file_and_dir_coexist = false`).
  - `CapabilityOverrideLayer::from_overrides(input)` parses comma-separated `key=value` tokens left-to-right against both the `Capability` and `Hints` manifests (their key sets are disjoint, zero ambiguity, no per-call `serde_json` round-trips):
    - Unknown keys or malformed values return `ErrorKind::ConfigInvalid` at layer construction.
    - Duplicate keys apply left-to-right (last assignment wins).
    - For limits, `none`/`null`/`unset` and `0` normalize to `None` (preserving compatibility with existing `write_multi_max_size=0` tests).
    - `presign=false` clears all four `presign_*` bits in sequence (`presign=false,presign_read=true` leaves only `presign_read = true`); `presign=true` returns `ErrorKind::ConfigInvalid`.
    - `Hints` keys (`shared`, `file_and_dir_coexist`, `dir_stat`) accept booleans, enabling `OPENDAL_TEST_CAPABILITY_OVERRIDES=file_and_dir_coexist=false` across Rust and all bindings.

### Static capability admission invariant

Static bits in `Capability` represent **planning-time atomic contracts** only. OpenDAL will not add static bits for best-effort hints, cross-option combinations (e.g., `append` + full-file `checksum`), per-algorithm matrices, or per-path `RouteLayer` differences.

## 2. Public opaque `Hints` type and `raw::Service::hints()`

### Representation and API

`Hints` in `core/core/src/types/hints.rs` (re-exported as `opendal::Hints`) is a public, opaque `Copy` struct with private storage and public methods (matching `Capability` and `Metadata` semver ergonomics):

```rust
#[derive(Copy, Clone, Default, PartialEq, Eq)]
pub struct Hints {
    bits: u64,
}
```

- **Size:** 8 bytes on all platforms (64 append-only hint slots defined in a single manifest alongside `Capability`).
- **Initial hints (3 predicate methods + fluent setters):**
  - `shared(&self) -> bool` / `with_shared(self, v: bool) -> Self`: independently constructed operators with the same configuration observe the same underlying storage (persistent/remote services including `cloudflare-kv` set `true`; in-process caches and exclusive-lock embedded engines—`memory`, `dashmap`, `moka`, `mini_moka`, `cacache`, `persy`, `redb`, `rocksdb`, `sled`, `sqlite`, and `foyer` unless constructed from an externally shared handle—stay `false`).
  - `file_and_dir_coexist(&self) -> bool` / `with_file_and_dir_coexist(self, v: bool) -> Self`: a file `a` and a directory prefix `a/b` can coexist simultaneously (flat object/KV stores including `etcd` and `sqlite` set `true`; tree/folder-model services—filesystems, WebDAV, cloud drives, `remotestorage`, `hf` repo mode, `git`, `github`, `ipfs`, `ipmfs`, `s3` Express directory buckets, and known POSIX/tree S3 presets such as `minio`—stay `false`).
  - `dir_stat(&self) -> bool` / `with_dir_stat(self, v: bool) -> Self`: on this composed operator stack, `stat("dir/")` accurately resolves existing directories (including implicit prefix directories when simulated) and returns `ErrorKind::NotFound` when absent.
- **`Debug`, `Serialize`, `Deserialize`:** Custom `Debug` prints set hint names; `Serialize`/`Deserialize` uses a flat map of canonical snake_case names with `#[serde(default)]` ignoring unknown keys.
- **Raw FFI bridge:** `Hints::to_raw_bits(&self) -> u64` for `bindings/c` and other language bindings.

### Propagation through `raw::Service`, `ServiceDyn`, and `OperatorInfo`

- **`raw::Service`:** adds required `fn hints(&self) -> Hints;` (no default implementation, parallel to `info(&self)` and `capability(&self)`). Every `Service` and `Layer` is compiler-enforced to declare or forward `hints()`, making silent dropping impossible by construction.
- **`ServiceDyn` / blanket impls:** add `fn hints_dyn(&self) -> Hints` on `ServiceDyn`, forward it in `impl<T: ServiceDyn + ?Sized> Service for Arc<T>`, implement `fn hints(&self) -> Hints { Hints::default() }` in `impl Service for ()`, store `hints: Hints` in `OperatorInfo`, and update internal layer docs (`core/core/src/docs/internals/layer.rs`).
- **`OperatorInfo`:** exposes `pub fn hints(&self) -> Hints` alongside `capability(&self) -> Capability`.
- **`RouteLayer::hints(&self)`:** returns `self.inner.hints()` (matching `RouteLayer`'s documented contract that `OperatorInfo` describes the wrapped default operator).
- **`SimulateLayer::hints(&self)`:** forwards `self.srv.hints()`, elevating `.with_dir_stat(true)` when `self.config.stat_dir && inner_cap.stat() && inner_cap.list()` so:
  - Double-stacking `SimulateLayer` is naturally idempotent (`!inner_hints.dir_stat()` is false on the outer layer);
  - Pure KV/cache backends without `list` keep `hints().dir_stat() == false` truthfully;
  - Callers disabling `SimulateLayer::with_stat_dir(false)` on S3/Memory observe `hints().dir_stat() == false` truthfully.

## 3. Maximally simplified `SimulateLayer` and directory contracts (#9541)

### Ownership boundaries

| Operation | Owner | Rule |
| :--- | :--- | :--- |
| `create_dir` | `Service` | Never simulated by `SimulateLayer`. Flat services accepting trailing-`/` empty marker objects implement `Service::create_dir` directly and set `create_dir = true`. Services whose protocol forbids trailing-`/` writes set `create_dir = false`. |
| `create_dir("/")` | `Service` (never bypassing `Servicer`) | When `cap.create_dir() == false`, `op.create_dir("/")` continues to fail with `ErrorKind::Unsupported` and passes through all layers. Inside `raw::write_empty_dir_marker` and marker-based `Service::create_dir` implementations, when `path == "/"` (or when the rooted key is empty), return `Ok(RpCreateDir::default())` without issuing an empty-key wire PUT (preventing S3 `CreateBucket` or GCS/AzBlob `400`). |
| `stat("dir/")` | `Service` when `hints.dir_stat()`; `SimulateLayer` when `!hints.dir_stat() && stat && list` | `SimulateLayer` simulates unconditional `stat("dir/")` via `list(limit=1)` **only** when `self.config.stat_dir && !inner_hints.dir_stat() && inner_cap.stat() && inner_cap.list()`, and elevates output `hints.dir_stat` to `true`. Zero implicit guessing from `!create_dir`. |
| `read_with_suffix` | `Service` if native; `SimulateLayer` if `read && stat` (or `content_length_hint`) | Advertised only when native or `read && stat`; uniformly gated across `Operator::read_inner`, `BufferStream`, `FuturesAsyncReader`, and `RouteService`; runtime preserves native no-stat suffix reads, `content_length_hint`, and `stat_with_version` validation. |
| `list_with_recursive`, `list_with_glob`, `delete_with_recursive` | Unchanged | Pure client-side composition over public `list` / `delete` contracts. |

### `SimulateLayer` deltas

1. **Remove `create_dir` simulation:** Delete `SimulateLayer::with_create_dir` and `SimulateService::simulate_create_dir`. `SimulateService::create_dir` forwards directly to `self.srv.create_dir(ctx, path, args)`.
2. **Simplify `simulate_stat` (zero heuristics):**
   - **Root `"/"`:** When `path == "/" && args.version().is_none()`, reject conditional requests with `ErrorKind::Unsupported`, otherwise return `Ok(RpStat::new(MetadataBuilder::dir().build()))`.
   - **Trailing-`/` directories (`path.ends_with('/')`):**
     - If `self.config.stat_dir && !self.srv.hints().dir_stat() && inner_cap.stat() && inner_cap.list() && args.version().is_none() && !args.is_conditional()`: call `self.srv.list(ctx, path, OpList { recursive: inner_cap.list_with_recursive(), limit: Some(1) })`; return `Ok(RpStat::new(MetadataBuilder::dir().build()))` if non-empty, or `Err(ErrorKind::NotFound)` otherwise. (Preserves zero extra `HEAD` latency, S3 list-only IAM compatibility, and B2 single-item cost.)
     - Otherwise (native `dir_stat == true` services—including `remotestorage`, `hf` repo mode, `webdav` with `disable_create_dir`—or conditional/versioned `stat("dir/")` on flat stores): forward directly to `self.srv.stat(ctx, path, args)`. If the returned metadata has `meta.is_file()`, return `ErrorKind::NotFound` (`"stat expected a directory, but found a file"`).
3. **Fix `read_with_suffix` advertisement, entry gating, and versioned safety (#9541 part 2):**
   - **Advertisement:** set `read_with_suffix = true` only when `cap.read_with_suffix() || (self.config.read_with_suffix && cap.read() && cap.stat())`.
   - **Uniform entry gating:** In `Operator::read_inner`, `BufferStream::create`, `FuturesAsyncReader::new`, and `RouteService`'s reader `open` boundary, when a request specifies `BytesRange::Suffix` without `content_length_hint` and `!srv.capability().read_with_suffix()`, fail fast with `ErrorKind::Unsupported` before issuing `stat` or `read`—fixing `CapabilityOverrideLayer("read_with_suffix=false")`, `SimulateLayer::with_read_with_suffix(false)`, and `RouteLayer` bypasses.
   - **Runtime (`SimulateService::read` and `SimulateReader::open` / `read`):** keep `simulate_read_with_suffix = self.config.read_with_suffix && inner_cap.read() && !inner_cap.read_with_suffix()` so `content_length_hint` works even when `!inner_cap.stat()`.
   - When resolving a suffix range without `content_length_hint`, `SimulateReader::stat_content_length` builds `OpStat` with `self.args.version()` and validates `inner_cap.stat()` and `op_stat.check(&inner_cap)` before calling `self.srv.stat`, returning `ErrorKind::Unsupported` if `stat` or `stat_with_version` is absent.

### Service migration rules and audited classifications (all 69 core services + `memory` + `integrations/object_store`)

1. **Flat object/KV services with explicit marker `create_dir = true` and native `hints.dir_stat = false`:**
   - Object stores: `s3` (`file_and_dir_coexist = !is_s3_express`, with tree-backed S3 presets such as `minio` setting `file_and_dir_coexist = false`), `gcs`, `gcs-grpc`, `azblob`, `oss`, `cos`, `obs`, `b2`, `swift`, `tos`, `vercel-blob`.
   - Integration service: `integrations/object_store` (`Service` impl sets `dir_stat = false`, `file_and_dir_coexist = true`, and adds `write_with_user_metadata = true` to match its existing `core.rs` implementation and writer test).
   - Local/KV stores: `memory`, `mysql`, `redis` (when standalone with `list = true`; cluster mode keeps `list = false`, `create_dir = false`, `dir_stat = false`), `redb`, `rocksdb`, `sled`. (`mysql` and `redis` also return `EntryMode::DIR` when `stat` hits a trailing-`/` marker key.)
   - `dashmap`, `moka`, `mini_moka`: either set `dir_stat = false` and remove their duplicated prefix scan in `stat()`, or retain their native scan with `dir_stat = true`.
   - All implement `Service::create_dir` directly using `opendal_core::raw::write_empty_dir_marker` (which handles `path == "/"` / empty rooted key as `Ok(())`).
2. **Non-`create_dir` services relying on `SimulateLayer` for `stat("dir/")` (`create_dir = false`, native `hints.dir_stat = false`):**
   - `lakefs` (`file_and_dir_coexist = true`).
   - `hf` in bucket mode (`repo_type = "bucket"`, `file_and_dir_coexist = true`; remove its unconditional fake `Ok(DIR)` in `hf/src/backend.rs` so nonexistent directories return `NotFound`).
3. **Native directory-stat services (native `hints.dir_stat = true`, passed through untouched by `SimulateLayer`):**
   - With `create_dir = true`, `file_and_dir_coexist = false`: all filesystems (`fs`, `compfs`, `monoiofs`, `opfs`), `webdav` (always `dir_stat = true`, decoupled from `disable_create_dir`), `sftp`, `ftp`, `hdfs`, `hdfs-native`, `webhdfs`, `hf3fs`, `azdls`, `azfile`, `dbfs`, `goosefs`, cloud drives (`dropbox`, `gdrive`, `onedrive`, `aliyun-drive`, `baidu-netdisk`, `koofr`, `pcloud`, `seafile`, `upyun`, `yandex-disk`), `ipmfs`, `github`.
   - With `create_dir = true`, `file_and_dir_coexist = true`: `etcd`, `sqlite`, `cloudflare-kv` (fixing `cloudflare-kv`'s `stat("a/")` so a coexisting file `"a"` does not mask `"a/"` prefix listing, and setting `shared = true`).
   - With `create_dir = false`, `file_and_dir_coexist = false`: `remotestorage` (restoring `write_can_empty = true`), `hf` in Git repo mode, and read-only `git` and `ipfs`.
4. **Pure flat KV/cache services without directory concepts (`create_dir = false`, `list = false`, `hints.dir_stat = false`):**
   - `cacache`, `d1`, `foundationdb`, `foyer` (`shared = false` unless externally shared handle is injected), `ghac`, `gridfs`, `http`, `memcached`, `mongodb`, `persy`, `postgresql`, `surrealdb`, `tikv`, `vercel-artifacts`.

### Behavior test and specification updates

- **`core/tests/behavior/async_stat.rs`:** gate `test_stat_nested_parent_dir` and nonexistent-directory `stat` checks directly on `op.info().hints().dir_stat()` (accurate under both `auto-simulate` and `SimulateLayer::with_stat_dir(false)`, covering `remotestorage`/`hf`/`lakefs`/`git`/`ipfs` and skipping pure KV/cache backends).
- **`core/tests/behavior/async_delete.rs`:** gate `test_remove_all_with_prefix_exists` directly on `op.info().hints().file_and_dir_coexist()` (keeping `hf`'s existing `remove_all` exemption, and setting `OPENDAL_TEST_CAPABILITY_OVERRIDES=file_and_dir_coexist=false` in `seaweedfs_s3` CI), removing the broken `!cap.create_dir` gate and `remotestorage` scheme skip—restoring real test execution on `s3`, `gcs`, `oss`, `azblob`, and `memory`.
- **Two-tier migration for removed best-effort presentation/override header tests (Rust / Go / Python):**
  - Generic behavior tests (`write && stat`, `compose && stat`, `presign_*`) verify that passing best-effort presentation or override headers **does not fail with `ErrorKind::Unsupported`**, completes the write/read cleanly, and if `meta.<field>()` returns `Some(actual)` asserts `actual == expected`.
  - Backend-specific strict round-trip persistence assertions (e.g., asserting S3/GCS returns `Cache-Control` / `Content-Type` / `Content-Language` and `presign + override_*` HTTP response headers) move to service-level integration tests or fixture-scoped expectations instead of generic capability-bit gates, avoiding failures on ~50 non-HTTP backends (`fs`, `sftp`, `redis`, etc.) and partial-override backends (`gcs`, `azblob`, `oss`, `cos`).
- **Portable specifications:** update `core/core/src/docs/specs/checksum.md` (remove `read_with_checksum` reference) and `core/core/src/docs/specs/metadata.md` (align presentation header best-effort note while preserving strict `copy` metadata replacement).

## 4. Single-track option validation and removal of `CapabilityCheckLayer`

1. **Remove `CapabilityCheckLayer`:** Remove `core/layers/capability-check`, the `layers-capability-check` facade feature, `bindings/java`'s `CapabilityCheckLayer`, and its documentation references.
2. **Option vs. base-operation dispatch boundary:**
   - `Op*::check(&self, cap: &Capability)` validates contract options (plus existing `compose` and `restore` base gates). Base operation availability for `stat`, `read`, `write`, `create_dir`, `delete`, `copy`, `rename`, and `list` remains enforced at the executing `Service` (and `RouteLayer`'s selected target).
3. **Uniform contract vs. best-effort policy (1:1 aligned with `Capability`):**
   - **Strict (`Op*::check` returns `ErrorKind::Unsupported` before I/O):**
     - All conditional and version flags (`*_with_if_*`, `*_with_version`, `*_with_source_*`), unhinted `BytesRange::Suffix` (`read_with_suffix`), `write_can_append`, `write_with_expires`, explicit `WriteChecksum` (`write_with_checksum`), `delete_with_recursive`, `list_with_{start_after,recursive,versions,deleted,glob}`.
     - `write_with_user_metadata`, `copy_with_user_metadata`, `compose_with_user_metadata`.
     - `copy_with_content_type` and `copy_with_content_language` — **preserved as Strict** per `core/core/src/docs/specs/metadata.md` (whole-metadata replacement and same-path copy unlock).
   - **Best-effort / Hints (never rejected by core `Op*::check`; removed from `Capability`):**
     - `write` and `compose` HTTP presentation headers (`content_type`, `content_disposition`, `content_encoding`, `content_language`, `cache_control`).
     - `stat` and `read` response-override headers (`override_content_type`, `override_content_disposition`, `override_cache_control`). (A service may still reject an override only when appending query parameters would break a protocol signature, such as `azblob` presigning with an existing SAS token.)
     - Read/stat checksum metadata hint (`OpStat::checksum(true)`, `OpRead::checksum(true)`, per `specs/checksum.md`) and `list` `limit` hint.
   - `MimeGuessLayer` removes its `write_with_content_type` gate and injects inferred `Content-Type` whenever the caller omitted it; `ChecksumLayer` attaches the read checksum hint unconditionally without gating on `read_with_checksum` (S3 continues guarding `x-amz-checksum-mode: ENABLED` internally).
4. **Decoupled `OpPresign` validation:**
   - Dedicated `OpPresign::from_stat/read/write/delete` + `OpPresign::check(&cap)`, wired into all four `Operator::presign_*` entrypoints and revalidated on `RouteLayer` targets.
   - Checks the matching `presign_{stat,read,write,delete}` bit independently of non-presign base bits (`read = false && presign_read = true` succeeds).
   - Rejects non-presignable options (`OpWrite::append()`, `OpWrite::expires()`, `OpDelete::recursive()`, and `BytesRange::Suffix` unless `cap.read_with_suffix()` is true) before validating shared contract option flags.
   - `SimulateService::presign` rejects `PresignOperation::Read(BytesRange::Suffix { .. }, _)` when `!inner_cap.read_with_suffix()`.
   - Service-specific presign restrictions (e.g., S3 Express write checksums; GCS/OSS/AzBlob/COS presign checksum/delete) remain in `Service::presign`.

## 5. C ABI v2 snapshot and multi-language bindings (#9264, #9352, #9353)

### C struct and safe explicit-capacity getter

Bump `opendal_c_abi_version()` from `1` to `2`, replace `opendal_capability` with a fixed 88-byte struct (`sizeof == 88` and identical byte offsets on all 32-bit and 64-bit targets; `alignof == 8` on 64-bit, `alignof == 4` on System V i386 — no Rust-only `align(8)` override), and expose `Hints` as a single `uint64_t` bitmask:

```c
typedef struct opendal_capability {
    uint32_t struct_size;          // offset 0: bytes written by library
    uint32_t _reserved;            // offset 4: always 0
    uint64_t flags[4];             // offset 8..40: 256 append-only contract bits (host endian u64 words)
    uint64_t write_multi_min_size; // offset 40: 0 when unset
    uint64_t write_multi_max_size; // offset 48: 0 when unset
    uint64_t write_total_max_size; // offset 56: 0 when unset
    uint64_t copy_multi_min_size;  // offset 64: 0 when unset
    uint64_t copy_multi_max_size;  // offset 72: 0 when unset
    uint64_t delete_max_size;      // offset 80: 0 when unset
} opendal_capability;              // total 88 bytes

// Pure out-param with explicit caller buffer capacity; never reads uninitialized `*cap`.
// If `info == NULL`, returns 0 without writing.
// If `cap == NULL || cap_size == 0`, returns `sizeof(opendal_capability)` without writing.
// Otherwise writes `written = min(cap_size, sizeof(opendal_capability))` bytes from a local
// snapshot via `memcpy`, sets `cap->struct_size = (uint32_t)written` when `cap_size >= 4`,
// and returns `sizeof(opendal_capability)`.
size_t opendal_operator_info_get_capability(
    const opendal_operator_info *info,
    opendal_capability *cap,
    size_t cap_size
);

// Hints snapshot (returns 0 if `info == NULL`):
uint64_t opendal_operator_info_get_hints(const opendal_operator_info *info);
```

And in `cbindgen.toml` **`trailer`** (emitted *after* all struct typedefs, with `opendal_capability_has` and `opendal_hints_has` listed in `[export] exclude` so the cdylib still exports them for dynamic FFI loaders without conflicting C11 `static inline` + `extern` declarations, and using constant offset `8u` verified in Rust via `const { assert!(core::mem::offset_of!(opendal_capability, flags) == 8); }` for Zig `translate-c` compatibility):

```c
static inline bool opendal_capability_has(const opendal_capability *cap, uint16_t bit) {
    if (cap == NULL || bit >= 256) {
        return false;
    }
    size_t word = (size_t)(bit / 64);
    size_t end_offset = 8u + (word + 1u) * sizeof(uint64_t);
    if (cap->struct_size < end_offset) {
        return false;
    }
    return ((cap->flags[word] >> (bit % 64)) & 1ULL) != 0;
}

static inline bool opendal_hints_has(uint64_t hints, uint16_t bit) {
    return bit < 64 && ((hints >> bit) & 1ULL) != 0;
}
```

- **Buffer safety invariants:** The library never reads uninitialized `*cap` (preventing UB in C/Zig callers such as `opendal_capability cap;` or `var cap = undefined`), and never writes past `cap_size` bytes. `opendal_capability_has` verifies `cap != NULL`, `bit < 256`, and `cap->struct_size` prefix bounds.
- **Append-only bit indices:** `OPENDAL_CAP_*` (`0..255`, including synthesized `OPENDAL_CAP_PRESIGN`) and `OPENDAL_HINT_*` (`0..63`) are generated directly from the `core` manifests; indices are never renumbered or reused.
- **Generator & binding updates:**
  - `dev/src/generate/c/options.rs`: rewrite `` `Capability::foo` `` doc links to `` `OPENDAL_CAP_FOO` `` for booleans and `` `opendal_capability.<limit>` `` for limits; drop references to removed best-effort hint flags.
  - `dev/src/generate/capabilities_docs.rs`: parse `Capability::new().with_*()` chains and `Hints` for `website/data/capabilities.json`.
  - **Go (`bindings/go`):** check `opendal_c_abi_version() == 2`, check `opendal_c_capability_size() >= unsafe.Sizeof(opendalCapability{})`, pass `unsafe.Sizeof(cap)`, decode `flags[4]` locally (1 FFI call for capability snapshot per `Info()`), upgrade limit accessors to `uint64`, expose `Hints`, and update `bindings/go/testdata/capability_layout.go`.
  - **Python (`bindings/python`):** expose `op.hints() -> Hints` alongside `op.capability()` (matching Python's direct operator methods without an `OperatorInfo` wrapper) and update `conftest.py` / `pickle` / `from_config` / `from_uri` tests from `capability().shared` to `hints().shared`.
  - **Java (`bindings/java`):** remove `CapabilityCheckLayer`, drop the 17 removed hints + `shared` from `Capability`, add `Hints`, and convert `Option<u64>` limits to `jlong` using saturating conversion `i64::try_from(v).unwrap_or(i64::MAX)` (preserving `-1L` as `None` without `u64::MAX -> -1L` wraparound).
  - **Node.js (`bindings/nodejs`):** keep existing `bigint | null` mapping for the six `Option<u64>` limits (matching `Metadata.contentLength` in `bindings/nodejs/generated.d.ts`) and add `Hints`.
  - **C++ / Zig / .NET / Ruby / Swift / OCaml:** C++ upgrades limits to `uint64_t` and adds `Hints`; Zig (`bindings/zig/src/opendal.zig`) updates its `Capability` / `Hints` wrappers to `opendal_capability_has` / `opendal_operator_info_get_hints`; `.NET` (`bindings/dotnet/src/capability.rs`) updates limits to `u64` (sentinel `u64::MAX`) and adds `Hints`; Ruby/Swift/OCaml update to the new `Capability` and `Hints` surfaces.

## 6. Compatibility and migration

- **Target release:** `v0.60.0` (before locking the 41 fields accumulated since `v0.59.5` and C ABI / Go `v0.2.0`), avoiding back-to-back breaking migrations in `v0.60` and `v0.61`.
- **Rust callers:** mechanical migration `cap.foo` -> `cap.foo()`, limit types `Option<usize>` -> `Option<u64>`, `cap.shared` -> `op.info().hints().shared()`, and remove checks on the 17 best-effort hint flags.
- **Rust service authors:** implement `fn hints(&self) -> Hints`; replace `Capability` struct literals with `Capability::new().with_*` chains; flat object/KV services implement explicit `create_dir` and set `Hints::new().with_dir_stat(false)` (native directory services set `.with_dir_stat(true)`).
- **Rust layer authors:** add `fn hints(&self) -> Hints { self.inner.hints() }` (compiler-enforced); replace manual field clearing with `without_<domain>()`; remove `SimulateLayer::with_create_dir` and `CapabilityCheckLayer`.
- **Bindings:** C bumps to ABI v2 with explicit `cap_size` and `opendal_operator_info_get_hints`; Go upgrades limit getters to `uint64`; Java removes `CapabilityCheckLayer`; Python adds `op.hints()` and moves `shared` there; Zig / .NET / C++ / Node / Ruby / Swift / OCaml align with the manifest. All deltas are documented in `core/core/src/docs/upgrade.md` and per-binding `upgrade.md`.

## 7. Validation

Observable acceptance criteria:
1. `size_of::<Capability>() == 80` and `size_of::<Hints>() == 8` on 32-bit and 64-bit targets; S3 5 GiB limits do not truncate on 32-bit targets, and buffer allocations clamp `u64` safely to `usize`.
2. `remotestorage` advertises `write_can_empty() == true`, `create_dir() == false`, `hints().shared() == true`, `hints().dir_stat() == true`, `hints().file_and_dir_coexist() == false`; empty-file behavior tests pass against real RSilo while `create_dir("a/")` and `create_dir("/")` both return `ErrorKind::Unsupported`.
3. `SimulateLayer::simulate_stat` uses `list(limit=1)` strictly when `self.config.stat_dir && !inner_hints.dir_stat() && inner_cap.stat() && inner_cap.list()` on unconditional, unversioned `stat("dir/")`, elevates `dir_stat` to `true` in its own `hints()`, leaves pure KV/cache backends (`!list`) at `dir_stat == false`, never hijacks `remotestorage` / `hf` repo / `webdav` (`disable_create_dir`), and preserves conditional/versioned `stat("dir/")` (including B2 versioned `NotFound`).
4. `create_dir("/")` succeeds as a no-op via `Service::create_dir` / `raw::write_empty_dir_marker` when `root == "/"` on S3/GCS/AzBlob/OSS/Memory without issuing an empty-key wire write, while returning `ErrorKind::Unsupported` on `create_dir == false` services and passing through all layers.
5. `SimulateLayer` advertises `read_with_suffix` only when native or `read && stat`; `Operator::read_inner`, `BufferStream`, `FuturesAsyncReader`, and `RouteService` reject unhinted suffix reads with `ErrorKind::Unsupported` when `!cap.read_with_suffix()`, preserve native no-stat suffix reads and `content_length_hint` without `stat`, and reject unhinted versioned suffix reads with `ErrorKind::Unsupported` when `stat_with_version == false`.
6. `MimeGuessLayer` injects inferred `Content-Type` on `webdav`, `vercel-blob`, and `memory` without a capability flag gate; `ChecksumLayer` sends read checksum hints without `read_with_checksum`; `RouteLayer` no longer needs cross-target `read_with_checksum` intersection and masks `compose_*` via `without_compose()`; `ImmutableIndexLayer` preserves `list_with_start_after`; `integrations/object_store` passes user-metadata and directory stat tests.
7. `async_stat.rs` parent/nonexistent dir tests run via `hints().dir_stat()` on `remotestorage`/`hf`/`lakefs` (and accurately respect `SimulateLayer::with_stat_dir(false)`); `test_remove_all_with_prefix_exists` runs via `hints().file_and_dir_coexist()` on `memory`/`s3` and skips cleanly on `fs`/`webdav`/`remotestorage`/`minio`/`seaweedfs_s3`/`s3` Express; generic write/compose/presign header tests pass across all ~69 backends without `Unsupported`.
8. `Op*::check` enforces all strict contract options (including `user_metadata` on `write`/`copy`/`compose` and all three `copy` metadata replacement fields per `specs/metadata.md`), allows HTTP presentation/override headers as best-effort, and `OpPresign::check` validates `presign_*` base bits independently while rejecting `append`, `expires`, `delete_with_recursive`, and unsimulated suffix ranges. `CapabilityCheckLayer` is removed.
9. C ABI v2 tests verify 88-byte `opendal_capability` layout (with `offset_of!(flags) == 8`), `opendal.h` compilation under C11/C++/Zig `translate-c`, `OPENDAL_CAP_*` checks (including synthesized `OPENDAL_CAP_PRESIGN`), short-buffer safety with trailing sentinel bytes untouched, `info == NULL` / `cap == NULL` / `cap_size == 0` guards, `opendal_operator_info_get_hints` / `OPENDAL_HINT_*`, Java `u64::MAX` saturation, Python `op.hints()`, and Go `Info()` reading the full capability snapshot in one FFI call with `uint64` limits.

# Drawbacks

- **Workspace-wide mechanical migration:** Converting `Capability` fields to methods, adding `fn hints(&self)` to `raw::Service`, removing 17 best-effort hint flags, and updating behavior tests touches all ~69 core services, `integrations/object_store`, layers, and language bindings.
- **One new public type (`Hints`):** Adds a minimal 8-byte opaque struct (`Hints`) to the public surface alongside `Capability`, eliminating hidden-bit hacks and keeping `Capability` strictly aligned with `ErrorKind::Unsupported` contracts.
- **Behavior change for `compose` presentation headers and `CapabilityCheckLayer` removal:** Callers relying on `compose_with_content_type` returning `ErrorKind::Unsupported` or on `CapabilityCheckLayer` rejecting `write_with_content_type` / stripping unsupported `list.limit` will now observe uniform best-effort behavior.
- **C ABI v2 bump:** C, Go, and Zig callers upgrading to `v0.60.0` must update to the 3-argument `opendal_operator_info_get_capability`, `OPENDAL_CAP_*`, and `opendal_operator_info_get_hints`.

# Rationale and alternatives

- **Why separate `Hints` from `Capability` instead of hiding private bits inside `Capability`?**
  Hiding private bits inside `Capability` breaks `Debug`/`PartialEq` equivalence, silently drops state across `Serialize`/`Deserialize`, bypasses `CapabilityOverrideLayer`, and preserves implicit probing under another name. A small, public, opaque `Hints` type propagated via a required `raw::Service::hints(&self)` method is compiler-enforced across all layers, observable, overridable, and keeps `Capability` 100% dedicated to strict contracts.
- **Why positive `Hints::dir_stat()` instead of negative `stat_dir_needs_list()`?**
  A negative `stat_dir_needs_list` cleared by default `SimulateLayer` would be `false` on 100% of default operators across all 11 languages, violating `DESIGN.md`'s rule that public methods serve real caller decisions. Positive `Hints::dir_stat()` cleanly distinguishes native/simulated directory-stat stacks (`true`) from pure KV/cache stacks and `with_stat_dir(false)` flat stacks (`false`), and drives both `SimulateLayer` and behavior tests without guessing.
- **Why remove the 17 best-effort hint flags instead of moving them into `Hints`?**
  Because core never rejects unsupported best-effort headers, 16 services already diverged across 28 write header sites (and 10 override header sites), actively breaking `MimeGuessLayer`. Moving unvalidated hints into `Hints` would only relocate chronic false negatives. Keeping `Hints` restricted to verifiable behavioral properties (`shared`, `file_and_dir_coexist`, `dir_stat`) keeps it honest and compact.
- **Why preserve 1:1 symmetry on contract options instead of merging empirically co-occurring pairs?**
  Empirical co-occurrence across today's backends is accidental and breaks symmetry with `Options` (`StatOptions`, `ReadOptions`, `RestoreOptions`, `CopyOptions`, `ComposeOptions`). Maintaining strict 1:1 naming makes the API immediately predictable and future-proof at zero ABI size cost inside `[u64; 4]`.
- **Why not add a `write_can_create_dir_marker` flag to `Capability` or `ServiceInfo`?**
  `SimulateLayer` should not fabricate backend-specific protocol conventions (`PUT dir/`) from unrelated flags; putting a marker hint on `ServiceInfo` violates `DESIGN.md` (`ServiceInfo` holds only immutable identity `scheme`/`root`/`name`).
- **Why not export 98 individual C accessor functions (#9353)?**
  Exporting 98 symbols locks symbol compatibility forever and turns Go's `op.Info()` into 98 FFI calls. The explicit-capacity 88-byte snapshot delivers both single-call performance and append-only binary compatibility.

# Prior art

- **OpenDAL RFC #8194 / #8196 (`Metadata` and `Op*` compaction):** Established opaque value types with typed accessors and single-source code generation (`dev/src/generate/metadata.rs`).
- **Explicit-size C ABI snapshots (Linux `copy_struct_from_user` / `statx`, Win32 `cbSize`):** Pairing an explicit caller buffer capacity parameter with a fixed-width bitset array prevents both uninitialized input reads and short-buffer overwrites across shared library upgrades.

# Unresolved questions

None.

# Future possibilities

- **Zero-I/O `Operator::can_*` probing:** Expose thin `can_write(path, &WriteOptions)` / `can_stat(path, &StatOptions)` probes reusing `Op*::from_options` and `RouteLayer` target selection for combination constraints and per-path routed capabilities without adding static bits.
- **Checksum algorithm discovery:** If callers later need upfront discovery of supported checksum algorithms (`CRC32C`, `SHA256`, `MD5`), it can live inside `Capability` as a compact private bitmask without changing public struct layout.
- **`github` `create_dir` `.gitkeep` behavior:** Reassess whether `core/services/github` should stop committing `.gitkeep` files on `create_dir` in a separate service-specific PR.
