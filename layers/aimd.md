# aimd (`AimdLayer`)

Category: Resilience & Traffic · Cargo feature: `layers-aimd` · [HTML](https://opendal.apache.org/layers/aimd/)

Adaptively pace HTTP storage requests using additive increase and multiplicative decrease (AIMD).

Each request carrying an OpenDAL `Operation` consumes one token from its read, write, delete, or list budget. Read and stat share the read budget; create_dir, write, copy, compose, rename, and restore share the write budget. Unmarked requests, presigning, and non-HTTP I/O are not paced.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::AimdLayer;

let op = op.layer(AimdLayer::default());
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `initial_rate` | float | No | Default: `2000`, Key: `layer.aimd.initial_rate` | Set the initial requests per second for each budget. Defaults to 2000, limited to the configured range. An explicit value must be in range. |
| `min_rate` | float | No | Default: `1`, Key: `layer.aimd.min_rate` | Set the minimum requests per second for each budget. Defaults to 1. |
| `max_rate` | float | No | Default: `5000`, Key: `layer.aimd.max_rate` | Set the maximum requests per second for each budget. Defaults to 5000. |
| `decrease_factor` | float | No | Default: `0.5`, Key: `layer.aimd.decrease_factor` | Set the rate multiplier after a throttled window. Defaults to 0.5. |
| `additive_increment` | float | No | Default: `300`, Key: `layer.aimd.additive_increment` | Set the requests per second added after an active window without throttling. Defaults to 300. |
| `window` | duration | No | Default: `1s`, Key: `layer.aimd.window` | Set the feedback window duration. Defaults to one second. |
| `burst` | integer | No | Default: `100`, Key: `layer.aimd.burst` | Set the token capacity for each budget. Buckets start full. Defaults to 100. |
