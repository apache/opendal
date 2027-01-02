# hdfs — Hadoop Distributed File System

Category: File Storage · Built-in (Cargo feature `services-hdfs`)

[HTML](https://opendal.apache.org/services/hdfs/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("hdfs", [
])?;
```

### Python

```python
import opendal

operator = opendal.Operator(
    "hdfs",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("hdfs", {
});
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | work dir of this backend |
| `name_node` | string | No | — | name node of this backend |
| `kerberos_ticket_cache_path` | string | No | — | kerberos_ticket_cache_path of this backend |
| `user` | string | No | — | user of this backend |
| `atomic_write_dir` | string | No | — | atomic_write_dir of this backend |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_append`
- **List**: `list`
- **Delete**: `delete`, `delete_with_recursive`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `rename_with_if_not_exists`, `create_dir`
