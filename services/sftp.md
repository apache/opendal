# sftp — SSH File Transfer Protocol

Category: Protocols · Built-in (Cargo feature `services-sftp`)

[HTML](https://opendal.apache.org/services/sftp/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("sftp", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("sftp", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "sftp",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("sftp", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("sftp", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `endpoint` | string | No | — | endpoint of this backend |
| `root` | string | No | — | root of this backend |
| `user` | string | No | — | user of this backend |
| `key` | string | No | — | key of this backend |
| `password` | string | No | — | Password for SSH password authentication, including an empty string. Mutually exclusive with `key`. |
| `known_hosts_strategy` | string | No | — | known_hosts_strategy of this backend |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_with_if_not_exists`
- **List**: `list`
- **Delete**: `delete`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `rename_with_if_not_exists`, `create_dir`
