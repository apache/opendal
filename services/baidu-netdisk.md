# baidu-netdisk — Baidu Netdisk

Category: Cloud SaaS · Built-in (Cargo feature `services-baidu-netdisk`)

[HTML](https://opendal.apache.org/services/baidu-netdisk/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("baidu-netdisk", [
    ("root".to_string(), "/apps/MyApp/data/".to_string()),
    ("access_token".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("root", "/apps/MyApp/data/");
config.put("access_token", "...");
Operator operator = Operator.of("baidu-netdisk", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "baidu-netdisk",
    root="/apps/MyApp/data/",
    access_token="...",
)
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("baidu-netdisk", opendal.OperatorOptions{
	"root": "/apps/MyApp/data/",
	"access_token": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | Yes | Example: `/apps/MyApp/data/` | Required absolute root inside `/apps/<application name>/`. |
| `access_token` | string | Yes | — | Required access token for the Baidu Netdisk Open Platform. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_suffix`
- **Write**: `write`, `write_can_empty`, `write_total_max_size` 16 MiB
- **List**: `list`
- **Delete**: `delete`, `delete_with_recursive`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `create_dir`
