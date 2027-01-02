# pcloud — pCloud

Category: Cloud SaaS · Built-in (Cargo feature `services-pcloud`)

[HTML](https://opendal.apache.org/services/pcloud/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("pcloud", [
    ("endpoint".to_string(), "...".to_string()),
])?;
```

### Python

```python
import opendal

operator = opendal.Operator(
    "pcloud",
    endpoint="...",
)
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root of this backend. All operations will happen under this root. |
| `endpoint` | string | Yes | — | pCloud endpoint address. |
| `username` | string | No | — | pCloud username. |
| `password` | string | No | — | pCloud password. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_suffix`
- **Write**: `write`
- **List**: `list`
- **Delete**: `delete`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `create_dir`
