# moka — Moka cache

Category: Key-Value · Built-in (Cargo feature `services-moka`)

[HTML](https://opendal.apache.org/services/moka/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("moka", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("moka", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "moka",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("moka", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("moka", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `name` | string | No | — | Name for this cache instance. |
| `max_capacity` | integer | No | — | Sets the max capacity of the cache. Refer to [`moka::future::CacheBuilder::max_capacity`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html#method.max_capacity) |
| `time_to_live` | duration | No | — | Sets the time to live of the cache. Refer to [`moka::future::CacheBuilder::time_to_live`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html#method.time_to_live) |
| `time_to_idle` | duration | No | — | Sets the time to idle of the cache. Refer to [`moka::future::CacheBuilder::time_to_idle`](https://docs.rs/moka/latest/moka/future/struct.CacheBuilder.html#method.time_to_idle) |
| `root` | string | No | — | root path of this backend |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete`
- **Hints**: `file_and_dir_coexist`, `dir_stat`
- **Other**: `create_dir`
