# ftp — File Transfer Protocol

Category: Protocols · Built-in (Cargo feature `services-ftp`)

[HTML](https://opendal.apache.org/services/ftp/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("ftp", [
])?;
```

### Python

```python
import opendal

operator = opendal.Operator(
    "ftp",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("ftp", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("ftp", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `endpoint` | string | No | — | endpoint of this backend |
| `root` | string | No | — | root of this backend |
| `user` | string | No | — | user of this backend |
| `password` | string | No | — | password of this backend |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_can_append`
- **List**: `list`
- **Delete**: `delete`
- **Hints**: `shared`, `dir_stat`
- **Other**: `create_dir`
