# mysql — MySQL

Category: Databases · Built-in (Cargo feature `services-mysql`)

[HTML](https://opendal.apache.org/services/mysql/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("mysql", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("mysql", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "mysql",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("mysql", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("mysql", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `connection_string` | string | No | — | This connection string is used to connect to the mysql service. There are url based formats. The format of connect string resembles the url format of the mysql client. The format is: `[scheme://][user[:[password]]@]host[:port][/schema][?attribute1=value1&attribute2=value2...` - `mysql://user@localhost` - `mysql://user:password@localhost` - `mysql://user:password@localhost:3306` - `mysql://user:password@localhost:3306/db` For more information, please refer to <https://docs.rs/sqlx/latest/sqlx/mysql/struct.MySqlConnectOptions.html>. |
| `table` | string | No | — | The table name for mysql. |
| `key_field` | string | No | — | The key field name for mysql. |
| `value_field` | string | No | — | The value field name for mysql. |
| `root` | string | No | — | The root for mysql. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `create_dir`
