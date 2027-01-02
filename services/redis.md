# redis — Redis

Category: Key-Value · Built-in (Cargo feature `services-redis`)

[HTML](https://opendal.apache.org/services/redis/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("redis", [
    ("db".to_string(), "1000".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("db", "1000");
Operator operator = Operator.of("redis", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "redis",
    db="1000",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("redis", {
  db: "1000",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("redis", opendal.OperatorOptions{
	"db": "1000",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `endpoint` | string | No | — | network address of the Redis service. Can be "tcp://127.0.0.1:6379", e.g. default is "tcp://127.0.0.1:6379" |
| `cluster_endpoints` | string | No | — | network address of the Redis cluster service. Can be "tcp://127.0.0.1:6379,tcp://127.0.0.1:6380,tcp://127.0.0.1:6381", e.g. default is None |
| `read_from_replicas` | bool | No | Default: `false` | Route read-only commands for `read` and `stat` to Redis Cluster replicas when available. Defaults to `false`. Enabling this option requires `cluster_endpoints`. Replication lag can cause stale results. For example, `read` or `stat` can briefly return `ErrorKind::NotFound` for a just-written key. OpenDAL returns a replica miss without retrying on the primary. |
| `connection_pool_max_size` | integer | No | — | The maximum number of connections allowed. default is 10 |
| `username` | string | No | — | the username to connect redis service. default is None |
| `password` | string | No | — | the password for authentication default is None |
| `root` | string | No | — | the working directory of the Redis service. Can be "/path/to/dir" default is "/" |
| `db` | integer | Yes | — | the number of DBs redis can take is unlimited default is db 0 |
| `default_ttl` | duration | No | — | The default ttl for put operations. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`, `write_with_if_not_exists` (When `cluster_endpoints` is not set), `write_with_expires`
- **List**: `list` (When `cluster_endpoints` is not set), `list_with_recursive` (When `cluster_endpoints` is not set)
- **Delete**: `delete`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `rename` (When `cluster_endpoints` is not set), `rename_with_if_not_exists` (When `cluster_endpoints` is not set), `create_dir` (When `cluster_endpoints` is not set)
