# Architecture and Design

This document defines the architectural model, ownership boundaries, public API invariants, and design principles for Apache OpenDAL. Priority ordering lives in [Vision](website/docs/02-vision.md), portable feature contracts live in [Specifications](rust/core/src/docs/specs/README.md), and concrete type inventories and runnable examples belong in [README.md](README.md) and API documentation.

## Scope and Ownership Boundaries

OpenDAL separates storage access into explicit layers of ownership so each concern evolves at its own boundary:

| Boundary | Owns | Excludes |
| :------- | :--- | :------- |
| `opendal-core` | Public API types, `raw` extension traits, default core layers, the built-in `memory` service, and portable storage semantics | Provider wire protocols, optional layers, concrete HTTP clients, and async runtimes |
| `opendal-blocking` | Synchronous operators and I/O adapters over the async core using a caller-provided Tokio runtime | Native blocking service operations and runtime creation |
| `opendal-reqsign` | Reqsign contexts, crypto provider selection, HTTP transport adapters, and signing error mapping | Credential discovery and signing algorithms |
| `opendal` facade | Re-exporting core, feature-gated wiring of blocking APIs, services and layers, and opt-in process defaults | Core storage semantics and backend protocol logic |
| Services (`rust/services/*`) | Provider protocols, request construction, response and error parsing, native limits, and typed builders and configs | Shared path normalization, capability gating, credential chains, request signing, and cross-cutting policies (retries, backoff, polling waits, timeouts, concurrency limits, caching, and operational logging/metrics) |
| Layers (`rust/layers/*`) | Independently composable cross-cutting policy over operations and runtime resources | Provider-specific protocol quirks |
| Transports & Executors | Concrete HTTP client and task-spawning adapters behind core transport and executor traits, including `rust/http-transports/web/` and `rust/executors/web/` | Storage semantics |
| Web binding (`bindings/web/`) | Package registration, Web Streams, the standalone JavaScript memory service and the shared Rust/Wasm adapter for Memory (browser and Workers) and OPFS (browser), plus a callback-based S3 package | Provider protocols, Rust configuration parsing and retry or timeout policy |
| Bindings (`bindings/*`) | Target-language idiomatic APIs, native types, and resource lifecycles over the Rust core | Divergent storage contracts |

- Keep services stateless protocol adapters: map one OpenDAL operation onto the backend protocol and translate errors faithfully (including `ErrorKind` and retryability). Never add retry loops, sleeps, timeouts, semaphores, caches, or multi-request failure recovery inside a service; if a backend endpoint cannot satisfy a capability natively without client-side recovery orchestration, withhold that capability rather than emulating it. Do not manufacture missing operations (`copy`, `rename`, or conditional mutations) with manual SQL transactions, isolation-level overrides, row-locking protocols (`FOR UPDATE`), post-failure existence probes, driver cancellation workarounds, or client-side read-delete-insert value copying.
- Authentication, credential chains, profile and environment loading, and request signing belong to `reqsign`. Services only wire in what `reqsign` provides and never re-implement credential discovery, token exchange, or signing locally.
- `opendal::*` is the public API surface; `opendal::raw::*` is the internal extension seam for service and layer authors. Public APIs must never expose `raw` types directly.
- Object storage workloads guide core representations and optimizations, while leaving room for file systems, key-value stores, and databases to execute the same operations cleanly.
- Assign behavior to the narrowest boundary that owns it: shared storage semantics to core, provider protocols and limits to the service, reusable policy to a layer, and language conventions to the binding.

The Web registry shares package loading across aliases. Each load creates a new service instance and adapter so request state stays local. The Web transport keeps an abort guard with each request and its response body until EOF. Dropping either early aborts that request alone.

The Web bundle registers the selected optional Rust layers and services with `OperatorRegistry`. The S3 package installs the host callback as a `WebTransport` on each operator’s base context. Adapters share a Wasm instance but keep separate transports. The shared Wasm adapter restricts service selection to the build list and passes the original URI and options through `OperatorUri`. Rust keeps its default layers and applies retry and timeout only when requested by the operator, in the configured order. `WebExecutor` supplies timers. The adapter races each signalled operation against cancellation. Dropping the Rust future cannot revoke an OPFS promise already dispatched by the browser.

Each generated Web package shares one trimmed Wasm module and unmodified wasm-bindgen glue across its services. Browsers load the module on first use. Workers import a compiled module and initialize it on first use. A panic can leave asynchronous calls unsettled. Applications that need fault isolation must discard the affected Worker or isolate.

## Core Primitives and Composition Topology

OpenDAL models storage access through six orthogonal primitives:

| Primitive | Question Answered | Representation |
| :-------- | :---------------- | :------------- |
| `Builder` / `Configurator` | How is a storage backend configured and constructed? | Typed service builders and serializable configs |
| `Service` / `ServiceInfo` / `Servicer` | What backend executes protocol operations and what is its identity? | `raw::Service` with concrete `oio::*` bodies, erased once at `ServiceDyn` into `Servicer` |
| `OperationContext` | What runtime resources execute I/O and background tasks? | Composed transport and executor passed per operation |
| `Layer` | What cross-cutting policy intercepts operations or runtime resources? | Object-safe two-plane trait (`apply_service` and `apply_context`) |
| `Operator` | What handle do applications hold and share for one root? | Cheap `Clone`, `Send + Sync`, type-erased, immutable handle |
| Stateful handles | What multi-step operation retains protocol state or resources? | Owned public handles over `oio::*` bodies constructed by `raw::Service` factories |

- `raw::Service` keeps operation body types as concrete associated `oio::*` traits (using `()` when unsupported) and erases services and bodies once at `ServiceDyn` / `Servicer`, avoiding nested dynamic dispatch inside backends. One-shot operations on `raw::Service` are `async`. Stateful operations use synchronous factories to construct bodies that drive I/O.
- `ServiceInfo` holds only immutable backend identity (`scheme`, `root`, `name`). `OperationContext` carries runtime resources, and `Op*` arguments carry operation-specific options. Services read transports and executors from `&OperationContext` at call time and never cache them at build time.
- `Operator` stores its base service, base `OperationContext`, and an immutable ordered list of layers. Adding a layer or replacing base resources rebuilds the operator using the existing layer instances. The operator invokes every `apply_service` hook in insertion order, followed by every `apply_context` hook in the same order against the final service stack. Existing clones and in-flight operations keep their previous stack, and replacing a transport after attaching observability layers stays consistent.
- `Operator::new` installs core infrastructure layers (`ErrorContextLayer` and `CompleteLayer`, configured by `Fallbacks`) in fixed order before user layers. Calling `Operator::with_fallbacks` updates `Fallbacks` and replays the stack.
- `Layer` hooks take `&self` and must remain `Send + Sync` across cloned operators and concurrent calls. Context layers that wrap a transport or executor must forward through the previous resource unless explicit replacement is intended, so lower layers remain effective.
- Core reads, writes, listing, and blocking I/O work without the `futures` feature. The facade enables it by default for `Stream`, `Sink`, and asynchronous I/O adapters. HTTP transports and layers exchange chunks through `HttpBodyStream` independently of these adapters.
- Core primitives avoid hidden global singletons; process-wide registries and default runtime resources are opt-in facade conveniences that applications can override or disable.

## Public API Grammar and Surface Discipline

- Start every API change from a concrete storage task a caller performs. A new type, operation, or option must simplify downstream code, prevent a real failure mode, or avoid wasted backend work.
- A public handle earns its place only when callers can use its lifetime to retain a resource or protocol state across calls—for example, reusing an open file handle across concurrent range reads or tracking a multipart upload. Stateless per-path object wrappers do not exist; operations live directly on `Operator`.
- Operations with options on `Operator` follow one uniform three-form grammar: a direct method for common defaults (`op.read`), a fluent `*_with` builder (`op.read_with`), and a `*_options` entry point taking a plain `options::*Options` struct (`op.read_options`). Keep one canonical path per concern instead of parallel API dialects.
- Rust operation options, including `FetchOptions`, are non-exhaustive so adding an optional field preserves source compatibility. Callers start from `Default` and assign public fields.
- Keep widely shared types (`Operator`, `Error`, `Metadata`, `Capability`, `Hints`) minimal. Adding a field or method requires a concrete caller outside the producing component that must branch or act on it, plus proof that an existing error kind, capability, or layer cannot carry the signal.
- Core and services maintain a single async implementation path. The `blocking` feature of `opendal` re-exports `opendal-blocking` as `opendal::blocking`. Its `Operator` captures the current Tokio handle and delegates storage operations to the async `Operator`.
- Every path accepted by `Operator` is normalized relative to the operator's root: `/` addresses the root, a trailing `/` denotes a directory, and file operations reject trailing-slash paths with `ErrorKind::IsADirectory`. Cross-operation path and directory contracts—including `create_dir`, prefix listing, recursive deletion, and `Hints::dir_stat` / `Hints::file_and_dir_coexist`—live in the [paths and directories specification](rust/core/src/docs/specs/paths-and-directories.md).
- Language bindings adapt surface naming, types, configuration entry points, and resource lifecycles to target-language idioms while preserving core storage semantics, error classification, capability guarantees, and [operator configuration](rust/core/src/docs/specs/operator-configuration.md) rules.

## Capabilities, Portability, and Simulation

- Define every portable operation by what the application must observe: which object is checked, when conditions or verifications take effect, and what remains visible on failure.
- `OperatorInfo::capability()` reports the effective `Capability` of the composed stack. Advertise an operation or option capability only where the composed stack satisfies its full observable contract, including commit-time atomicity and verification guarantees. A capability can also report a limit that applications use to plan operations.
- `OperatorInfo::hints()` reports storage properties of the composed stack, including whether operators share storage, whether file and directory paths can coexist, and whether stat resolves directories. Services declare these properties through `Service::hints()`. Layers forward them and update only the properties their operation wrappers affect.
- The capability manifest defines capability flags, size limits, and storage hints for the core types, bindings, and service catalog. Bindings preserve their semantics in each language's native types.
- OpenDAL accepts best-effort options such as presentation headers, checksum metadata requests, and listing page size independently of capability validation. Write, compose, and copy with metadata replacement preserve their file and byte semantics. Returned metadata follows the service's presentation header policy. See the [metadata specification](rust/core/src/docs/specs/metadata.md#presentation-headers).
- `Operator` validates correctness-critical options against the outermost composed `Capability` before dispatch and fails fast with `ErrorKind::Unsupported` instead of silently ignoring options. Layers that dispatch to a separate target service whose capability is not reflected by the outer stack must revalidate arguments against the target's capability before dispatch.
- OpenDAL acts as a client: services expose the full set of standard capabilities they implement without gating them behind `enable_*` configuration switches. If a deployment does not support a feature, the server's own error surfaces naturally as it would through a vendor SDK. Withhold a capability only when advertising it causes silent incorrectness (wrong data or skipped verification) and document why. Non-standard protocol extensions absent from most servers are the narrow exception.
- Services own directory creation. Flat services that accept trailing-slash markers can create them through their native writer. If a service does not implement directory creation, the operation returns `Unsupported` even for the operator root.
- `CompleteLayer` enforces core path and prefix-listing contracts unconditionally for standard operators: unconditional, unversioned `stat("/")` returns `EntryMode::DIR` (conditional unversioned requests return `Unsupported`, and versioned requests forward to the service), non-root trailing-slash `stat` resolving to a file returns `NotFound`, and non-recursive `list("prefix")` on services without native `list_with_recursive` lists the parent directory through `PrefixLister`.
- `Fallbacks` controls five opt-out client-side fallbacks (`dir_stat`, `suffix_read`, `recursive_list`, `glob_list`, and `recursive_delete`), all enabled by default across Rust and language bindings and configurable via `Operator::with_fallbacks` or registry options (`fallbacks`, `fallbacks.<name>`):
  - With `dir_stat` enabled, OpenDAL resolves an unconditional, unversioned stat of a non-root directory through a listing that asks for one entry. This requires stat and list support and an inner stack whose `Hints::dir_stat()` is false, and updates effective `Hints::dir_stat()` to true. Conditional and versioned requests forward to the inner stack.
  - Readers stream suffixes without splitting them into chunks unless the caller supplies a content length hint. When a service lacks native suffix support, `CompleteLayer` owns the `suffix_read` fallback. It stats the requested version and revalidates the length when opening the forward range.
  - Services with native recursive deletion clear the configured root in place by deleting its children or reject root deletion with `Unsupported`. Simulated recursive deletion requires effective `list_with_recursive` support, prunes unrelated directories before descent, collects all targets before mutation so pagination stays stable, and rejects versioned or conditional `OpDelete` options with `ErrorKind::Unsupported`.
  - Client-side glob listing provides minimal, deterministic fallbacks by pruning directories serially or filtering a recursive listing when the pattern visits a whole subtree. Workload-specific optimizations belong in opt-in layers.
- Every fallback or simulation must pass two gates:
  1. **Semantic fidelity**: It preserves the operation's contract under concurrency, partial failure, and retry. Never emulate an atomic conditional mutation with a `stat` followed by an unconditional write; return `ErrorKind::Unsupported` when the service cannot enforce the condition at commit.
  2. **Predictable cost**: Its request and I/O amplification is bounded and visible to callers. Never silently turn a listing query into per-entry `stat` requests. Glob simulation must not use `stat` to decide whether a candidate matches.
- [Listing metadata completion](rust/core/src/docs/specs/metadata.md#listing-metadata-completion) is a narrow, documented exception. It uses `stat` only for non-deleted `Unknown` entries already returned by a listing to resolve their mode and obtain an authoritative length for files. This can add I/O for every entry, even on a glob listing.
- Cross-operation portable contracts live in [rust/core/src/docs/specs/](rust/core/src/docs/specs/README.md), and capability-gated behavior tests under `rust/opendal/tests/behavior/` provide executable conformance coverage. Service behavior changes require reproduction and verification against the actual service rather than protocol docs, emulators, or fabricated responses alone.

## Data Model and Lifecycle Invariants

- Pull writes accept a stable byte sequence. A reader range has an exact length and must yield identical bytes on every replay until the write finishes. The service can schedule independent ranges, one per writer call. Services and layers must reject unsupported inputs without silently collecting an object or part. Source-side caching and prefetch still affect memory use.
- A [resumable writer](rust/core/src/docs/specs/write-resumption.md) checkpoints the contiguous prefix of confirmed bytes in an opaque serializable token. The synchronous writer factory restores the saved receipts and offset locally. Callers replay from that offset. Buffered data, in-flight requests and completions beyond a gap cannot advance the checkpoint.
- Push writers accept incremental buffers. A service's ability to accept multiple buffers is independent of pull-write support.
- A [resumable listing](rust/core/src/docs/specs/list-resumption.md) checkpoints the next entry through the existing list handle. Services own native cursors, the page adapter tracks buffered progress, and transparent layers forward checkpoints synchronously. Simulated traversal cannot resume from a single service cursor. Only observed EOF ends a resumable listing.
- `Buffer` stores contiguous or non-contiguous `Bytes` chunks and clones cheaply by reference count. Services and layers stream payloads without forcing extra copies or linearizing buffers until a caller requests contiguous memory.
- `Metadata` is an owned, immutable value detached from response, reader, and lister lifetimes, sharing immutable storage across clones. Evaluate representation changes across the full application lifecycle: holding and cloning large listing results can outweigh construction cost.
- Write calls are all-or-nothing per buffer: accepting a buffer means all bytes were accepted, never a silent partial write.
- Stateful mutation handles require explicit `close()` to flush, commit, and return resulting metadata or completion, and `abort()` to cancel pending work where supported. Terminal failure or abort poisons the handle so subsequent calls cannot drive it further or report success; dropping a handle must never fabricate a successful commit.

## Error Handling and Operational Safety

- `Error` separates *what failed* (`ErrorKind`) from *whether retrying makes sense* (retry status: permanent, temporary, or persistent).
- Separate single-request recovery from cross-request pacing. Per-operation retry backoff belongs in `RetryLayer`; server backpressure signals that affect subsequent requests (`Retry-After`, throttling, adaptive concurrency) belong in a shared cross-request pacing layer rather than per-operation retry or extra fields on `Error`.
- Restrict expensive diagnostics such as backtrace capture to unexpected errors so expected control-flow failures stay cheap, and attach structured operation context in a single core layer rather than repeating it per service.
- Credentials, tokens, and signed query parameters must never leak into `Debug` output, logs, or `Error` context.
- Services defend against real-world backend quirks even when extra checks add work—such as inspecting HTTP 200 error bodies, validating response lengths, and refusing to commit on verification mismatch.
