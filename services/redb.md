# redb — redb

Category: Key-Value · Built-in (Cargo feature `services-redb`)

[HTML](https://opendal.apache.org/services/redb/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("redb", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("redb", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "redb",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("redb", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("redb", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `datadir` | string | No | — | path to the redb data directory. |
| `table` | string | No | — | The table name for redb. |
| `root` | string | No | — | The root for redb. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete`
- **Hints**: `file_and_dir_coexist`
- **Other**: `create_dir`
