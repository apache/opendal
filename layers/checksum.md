# checksum (`ChecksumLayer`)

Category: Data & Compatibility · Cargo feature: `layers-checksum` · [HTML](https://opendal.apache.org/layers/checksum/)

Request native write checksums and verify stored full-object checksums during reads.

By default the layer requests `WriteChecksum::Fast` on writes without an explicit checksum. In best-effort mode, the layer uses the original write arguments if validation or writer selection rejects the policy as unsupported. Explicit per-write checksums, including `WriteChecksum::Expected`, take precedence. The layer uses streaming `Writer::copy_from` when a write policy is configured and the inner service advertises write checksums.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::ChecksumLayer;

let op = op.layer(ChecksumLayer::new());
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `write` | enum | No | Default: `fast`, Values: `none`, `any`, `fast`, `crc32c`, `crc64nvme`, `crc64ecma`, `md5`, `sha1`, `sha256`, Key: `layer.checksum.write` | Request a full-file checksum with `algo` on writes without an explicit checksum. This applies `WriteChecksum::Algo`. |
| `require_write` | bool | No | Default: `false`, Key: `layer.checksum.require_write` | Require support for the configured write checksum policy. When the policy is active, writes using it return `Unsupported` if the service cannot apply it. |
| `verify_read` | bool | No | Default: `true`, Key: `layer.checksum.verify_read` | Enable or disable read verification. Disabling verification also disables automatic checksum requests and the requirement configured by `with_require_read`. |
| `require_read` | bool | No | Default: `false`, Key: `layer.checksum.require_read` | Require a supported checksum for recognizable whole-object reads. If verification is enabled and the response has no supported checksum, the read returns `Unsupported`. |
