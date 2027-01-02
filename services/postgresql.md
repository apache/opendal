# postgresql — PostgreSQL

Category: Databases · Built-in (Cargo feature `services-postgresql`)

[HTML](https://opendal.apache.org/services/postgresql/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("postgresql", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("postgresql", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "postgresql",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("postgresql", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("postgresql", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root of this backend. All operations will happen under this root. Default to `/` if not set. |
| `connection_string` | string | No | — | The URL should be with a scheme of either `postgres://` or `postgresql://`. - `postgresql://user@localhost` - `postgresql://user:password@%2Fvar%2Flib%2Fpostgresql/mydb?connect_timeout=10` - `postgresql://user@host1:1234,host2,host3:5678?target_session_attrs=read-write` - `postgresql:///mydb?user=user&host=/var/lib/postgresql` For more information, please visit <https://docs.rs/sqlx/latest/sqlx/postgres/struct.PgConnectOptions.html>. |
| `table` | string | No | — | the table of postgresql |
| `key_field` | string | No | — | the key field of postgresql |
| `value_field` | string | No | — | the value field of postgresql |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`
- **Delete**: `delete`
- **Hints**: `shared`, `file_and_dir_coexist`
