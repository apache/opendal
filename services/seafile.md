# seafile — Seafile

Category: Cloud SaaS · Built-in (Cargo feature `services-seafile`)

[HTML](https://opendal.apache.org/services/seafile/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("seafile", [
    ("repo_name".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("repo_name", "...");
Operator operator = Operator.of("seafile", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "seafile",
    repo_name="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("seafile", {
  repo_name: "...",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("seafile", opendal.OperatorOptions{
	"repo_name": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root of this backend. All operations will happen under this root. |
| `endpoint` | string | No | — | endpoint address of this backend. |
| `username` | string | No | — | username of this backend. |
| `password` | string | No | — | password of this backend. |
| `repo_name` | string | Yes | — | repo_name of this backend. required. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`
- **List**: `list`
- **Delete**: `delete`
- **Hints**: `shared`, `dir_stat`
- **Other**: `create_dir`
