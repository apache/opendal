# dropbox — Dropbox

Category: Cloud SaaS · Built-in (Cargo feature `services-dropbox`)

[HTML](https://opendal.apache.org/services/dropbox/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("dropbox", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("dropbox", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "dropbox",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("dropbox", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("dropbox", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root path for dropbox. |
| `access_token` | string | No | — | access token for dropbox. |
| `refresh_token` | string | No | — | refresh_token for dropbox. |
| `client_id` | string | No | — | client_id for dropbox. |
| `client_secret` | string | No | — | client_secret for dropbox. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_suffix`
- **Write**: `write`
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete`, `delete_with_recursive`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `create_dir`
