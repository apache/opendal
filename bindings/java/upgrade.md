# Unreleased

## Consolidate S3 providers

Use the `s3` scheme and `ServiceConfig.S3` with `provider` in place of the
removed preset schemes and config classes (for example,
`ServiceConfig.S3.builder().provider("minio").bucket("bucket").endpoint("https://minio.example.com").build()`).
`r2`, `oci`, and `supabase` retain their own schemes and config classes
(`ServiceConfig.R2`, `ServiceConfig.Oci`, `ServiceConfig.Supabase`) and are
enabled automatically with `services-s3`. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061)
for the complete mapping.

## SFTP timeouts

Remove `acquireTimeout` and `connectTimeout` calls from
`ServiceConfig.Sftp.builder()`. To set operation and I/O deadlines, apply
`new TimeoutLayer(timeout, ioTimeout)` to the operator.

## Write checksum intents

Use `WriteOptions.builder().checksum(...).build()` with `Operator.write`,
`AsyncOperator.write`, `Operator.createOutputStream`, or
`AsyncOperator.presignWrite` to request native checksum verification:

- `WriteChecksum.any()` lets the service choose a native checksum (per-part or
  full-file verification).
- `WriteChecksum.algorithm(name)` computes and verifies a full-file checksum
  using one of `crc32c`, `crc64nvme`, `crc64ecma`, `md5`, `sha1`, or `sha256`.
- `WriteChecksum.expected(name, digest)` or
  `WriteChecksum.expected(metadata.getChecksum())` verifies the written object
  against a caller-supplied full-file raw digest before commit.

Unrecognized algorithm names and wrong-length digests fail with
`OpenDALException.Code.ConfigInvalid`. Unsupported services, intents,
algorithms, or append combinations fail with
`OpenDALException.Code.Unsupported` before I/O. Pre-commit rejections report
`OpenDALException.Code.ChecksumMismatch`.

## Full-file checksums on stat

Use `StatOptions.builder().checksum(true).build()` with `Operator.stat` or
`AsyncOperator.stat` to request a stored full-file checksum. The hint defaults
to `false`. Services can ignore it or return a checksum by default.

`Metadata.getChecksum()` returns `null` when the service omits the checksum.
Otherwise, `getAlgorithm()` returns the algorithm name and `getDigest()`
returns a copy of the raw digest bytes. OpenDAL retrieves this metadata
without downloading the file.

## Native TiKV service removal

The default Java build no longer accepts the `tikv` scheme. Replace
`tikv` operators created from string configuration or URIs.
See the [TiKV migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-tikv-service-removal).

## Recursive deletion

On `Operator` and `AsyncOperator`, replace `op.removeAll(path)` with
`op.delete(path, DeleteOptions.builder().recursive(true).build())`.
Deletion remains non-recursive by default.

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

## Native monoiofs service removal

Replace `ServiceConfig.Monoiofs` with `ServiceConfig.Fs` for ordinary
local file I/O. The default Java build already supports `fs`.
See the [monoiofs migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-monoiofs-service-removal).

## Native IPFS and IPMFS service removal

The Java binding removes `ServiceConfig.Ipfs`, `ServiceConfig.Ipmfs`, and the
`ipfs` and `ipmfs` schemes.
See the [IPFS and IPMFS migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal).

## Capabilities, storage hints, and best-effort options

Read `operator.info.hints.shared` in place of
`operator.info.capability.shared`. The `Hints` snapshot also reports
`fileAndDirCoexist` and `dirStat`. Capability limits use `long` with
`-1L` for an unset limit and `Long.MAX_VALUE` for larger unsigned values.

Remove `CapabilityCheckLayer` from operator setup. Submit presentation
headers, response overrides, and list page limits directly through their
operation options. Services may ignore these options, and their capability
flags have been removed. A write with `userMetadata`, including an empty map,
requires `writeWithUserMetadata`. The deprecated positional `Capability` constructors
ignore their retired flags. Use `Capability.builder()` to construct snapshots.

## Map-valued `ServiceConfig` fields

`ServiceConfig.configMap()` now passes `ServiceConfig.S3.assumeRoleSessionTags` and
`ServiceConfig.HdfsNative.options` as one option each, whose value is a JSON object string,
such as `assume_role_session_tags` = `{"Team":"data"}`. Earlier versions merged the map's
entries into the top-level options. The service ignored most entries, and an entry whose key
matched another option after lowercasing, such as `Region`, could replace that option.

- S3 session tags now reach STS `AssumeRole` when `roleArn` is set. The role's trust policy
  must allow `sts:TagSession`, or `AssumeRole` fails. If it does not, leave
  `assumeRoleSessionTags` unset.
- If you relied on a merged entry to set a service option, set that option directly.
- Code that reads `configMap()` directly no longer finds the map's entries as top-level
  entries. It finds one entry per map field, under `assume_role_session_tags` or `options`,
  and must decode that JSON object string to read the map.

## Moka and MiniMoka configuration durations

`ServiceConfig.Moka` and `ServiceConfig.MiniMoka` now use `java.time.Duration`
for `timeToLive` and `timeToIdle`. Replace values such as `"5s"` with
`Duration.ofSeconds(5)`. Configuration passed as a string map continues to
accept duration strings.

## Native Alluxio service removal

The Java binding removes `ServiceConfig.Alluxio` and the `alluxio` scheme.
If you use this service, see the
[Alluxio service migration guidance](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-alluxio-service-removal).

## `RouteLayer` target overloads

`RouteLayerBuilder.route` accepts either an `Operator` or an `AsyncOperator`.
When recompiling `route(pattern, null)`, cast the null to the intended type,
for example `route(pattern, (AsyncOperator) null)`. The selected overload
throws `NullPointerException`.

## Invalid list and write option bounds

Invalid values for `ListOptions.limit`, `WriteOptions.concurrent`, and
`WriteOptions.chunk` now report `OpenDALException.Code.ConfigInvalid`. Update
handlers that check for `Unexpected` for these options. Catch these exceptions
around the operation call. Async list, write, and presigned write calls throw
these exceptions before returning a future.

Leave `limit` and `chunk` unset or use `-1L` to select the default. Leave
`concurrent` unset for the default of `1` or supply a positive value.

# Upgrade to v0.50

## Breaking change

### `OperatorInfo` exposes a single capability

`OperatorInfo.fullCapability` and `OperatorInfo.nativeCapability` have been replaced by `OperatorInfo.capability`.

```diff
-Capability caps = operator.info().fullCapability;
+Capability caps = operator.info().capability;
```

# Upgrade to v0.49

## Breaking changes

### Hugging Face config requires `repoType`

`ServiceConfig.Hf` no longer relies on the backend's implicit `model` default. Set `repoType` explicitly when creating Hugging Face operators:

```diff
 ServiceConfig.Hf config = ServiceConfig.Hf.builder()
+    .repoType("model")
     .repoId("username/repo")
     .build();
```

Use the appropriate value for the repository: `model`, `dataset`, `space`, or `bucket`.

### Generated service configs use canonical service names

Generated `ServiceConfig` entries now use canonical OpenDAL service names.

- Replace `ServiceConfig.Huggingface` with `ServiceConfig.Hf`.
- `scheme()` now returns hyphenated canonical service names for affected services, such as `aliyun-drive`, `cloudflare-kv`, `hdfs-native`, `vercel-artifacts`, `vercel-blob`, and `yandex-disk`, instead of the previous underscore variants.

### Removed services

The following services have been removed:

- **Chainsafe** service has been removed ([PR-5744](https://github.com/apache/opendal/pull/5744/)) - The service has been sunset.
- **libsql** service has been removed ([PR-5616](https://github.com/apache/opendal/pull/5616/)) - Dead service removal.

### Batch operations removed

[PR-5393](https://github.com/apache/opendal/pull/5393/) removes the batch concept from OpenDAL. All batch-related operations and capabilities have been removed.

### Capability changes

- `write_multi_align_size` capability has been removed ([PR-5322](https://github.com/apache/opendal/pull/5322/))
- Added new `shared` capability ([PR-5328](https://github.com/apache/opendal/pull/5328/))

### Options-based API

New options classes have been introduced for structured operation configuration:

- `ReadOptions` - for read operations
- `WriteOptions` - for write operations  
- `ListOptions` - for list operations
- `StatOptions` - for stat operations

Example usage:

```java
// Read with options
ReadOptions options = ReadOptions.builder()
    .range(0, 1024)
    .ifMatch("etag")
    .build();
byte[] data = operator.read("path/to/file", options);

// Write with options
WriteOptions options = WriteOptions.builder()
    .contentType("text/plain")
    .cacheControl("max-age=3600")
    .build();
operator.write("path/to/file", data, options);
```

# Upgrade to v0.48

## Breaking change

[PR-6169](https://github.com/apache/opendal/pull/6169/) The `append` method in `AsyncOperator` has been deprecated. Please use the `write` method with `WriteOptions.builder().append(true).build()` instead.

# Upgrade to v0.47

## Breaking change

artifactId of the `opendal-java` has changed from to `opendal` to align with the convention of entire OpenDAL project.

```diff
<dependencies>
<dependency>
  <groupId>org.apache.opendal</groupId>
-  <artifactId>opendal-java</artifactId>
+  <artifactId>opendal</artifactId>
  <version>${opendal.version}</version>
</dependency>
<dependency>
  <groupId>org.apache.opendal</groupId>
-  <artifactId>opendal-java</artifactId>
+  <artifactId>opendal</artifactId>
  <version>${opendal.version}</version>
  <classifier>${os.detected.classifier}</classifier>
</dependency>
</dependencies>
```

# Upgrade to v0.46

## Breaking change

[PR-4641](https://github.com/apache/opendal/pull/4641/) renames async `Operator` to `AsyncOperator` and `BlockingOperator` to `Operator`.

# Upgrade to v0.44

## Breaking change

Because of [a TLS lib issue](https://github.com/apache/opendal/issues/3650), we temporarily disable the `services-ftp` feature.

# Upgrade to v0.41

## Breaking change for constructing operators

[PR-3166](https://github.com/apache/opendal/pull/3166) changes the API for constructing operators:

Previous:

```java
new BlockingOperator(scheme, config);
new Operator(scheme, config);
```

Current:

```java
BlockingOperator.of(scheme, config);
Operator.of(scheme, config);
```

Now, there is no public constructor for operators, but only factory methods. In this way, the APIs are free to do arbitrary verifications and preparations before constructing operators.
