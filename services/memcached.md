# memcached — Memcached

Category: Key-Value · Built-in (Cargo feature `services-memcached`)

[HTML](https://opendal.apache.org/services/memcached/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("memcached", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("memcached", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "memcached",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("memcached", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("memcached", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `endpoint` | string | No | — | network address of the memcached service. For example: "tcp://localhost:11211" |
| `enable_tls` | bool | No | — | Enable TLS for TCP connections. Defaults to false. The server certificate must match the endpoint host and a native trust root. |
| `root` | string | No | — | the working directory of the service. Can be "/path/to/dir" default is "/" |
| `username` | string | No | — | Memcached username, optional. |
| `password` | string | No | — | Memcached password, optional. |
| `default_ttl` | duration | No | — | The default ttl for put operations. |
| `connection_pool_max_size` | integer | No | — | The maximum number of connections allowed. default is 10 |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`, `write_with_expires`
- **Delete**: `delete`
- **Hints**: `shared`, `file_and_dir_coexist`
