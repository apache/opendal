# onedrive — Microsoft OneDrive

Category: Cloud SaaS · Built-in (Cargo feature `services-onedrive`)

[HTML](https://opendal.apache.org/services/onedrive/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("onedrive", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("onedrive", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "onedrive",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("onedrive", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("onedrive", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | The root path for the OneDrive service for the file access |
| `access_token` | string | No | — | Microsoft Graph API (also OneDrive API) access token |
| `refresh_token` | string | No | — | Microsoft Graph API (also OneDrive API) refresh token |
| `client_id` | string | No | — | Microsoft Graph API Application (client) ID that is in the Azure's app registration portal |
| `client_secret` | string | No | — | Microsoft Graph API Application client secret that is in the Azure's app registration portal |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_none_match`
- **Read**: `read`, `read_with_if_none_match`, `read_with_suffix`
- **Write**: `write`, `write_with_if_match`, `write_total_max_size` 250 GiB
- **List**: `list`, `list_with_start_after`, `list_with_versions`
- **Delete**: `delete`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `create_dir`
