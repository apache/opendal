# opfs — Origin Private File System

Category: File Storage · Built-in (Cargo feature `services-opfs`)

[HTML](https://opendal.apache.org/services/opfs/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("opfs", [
])?;
```

### Python

```python
import opendal

operator = opendal.Operator(
    "opfs",
)
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root directory for this backend. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_multi`, `write_can_empty`
- **List**: `list`
- **Delete**: `delete`, `delete_with_recursive`
- **Hints**: `shared`, `dir_stat`
- **Other**: `create_dir`
