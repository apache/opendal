# foyer — Foyer hybrid cache

Category: Key-Value · Built-in (Cargo feature `services-foyer`)

[HTML](https://opendal.apache.org/services/foyer/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("foyer", [
])?;
```

### Python

```python
import opendal

operator = opendal.Operator(
    "foyer",
)
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("foyer", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `name` | string | No | — | Name for this cache instance. |
| `root` | string | No | — | Root path of this backend. |
| `memory` | integer | No | — | Memory eviction budget in bytes for the automatically built cache. Each entry counts the byte length of its stored path plus the logical length of its value, with a minimum charge of one byte. The stored path includes the normalized root and omits the leading slash. Foyer can retain an entry whose weight exceeds its shard's budget. Default is 1 GiB. |
| `disk_path` | string | No | — | Disk cache directory path. If set, enables hybrid cache with disk storage. Data will be persisted to this directory when memory cache is full. |
| `disk_capacity` | integer | No | — | Disk cache total capacity in bytes. Only used when `disk_path` is set. |
| `disk_file_size` | integer | No | — | Individual cache file size in bytes. Default is 1 MiB. Only used when `disk_path` is set. |
| `recover_mode` | string | No | — | Recovery mode when starting the cache. Valid values: "none" (default), "quiet", "strict". - "none": Don't recover from disk - "quiet": Recover and skip errors - "strict": Recover and panic on errors |
| `shards` | integer | No | — | Number of shards for concurrent access. Default is 1. Higher values improve concurrency but increase overhead. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`
- **Delete**: `delete`
- **Hints**: `shared` (Requires `cache`), `file_and_dir_coexist`
