# gdrive — Google Drive

Category: Cloud SaaS · Built-in (Cargo feature `services-gdrive`)

[HTML](https://opendal.apache.org/services/gdrive/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("gdrive", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("gdrive", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "gdrive",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("gdrive", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("gdrive", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | The root for gdrive |
| `access_token` | string | No | — | Access token for gdrive. |
| `refresh_token` | string | No | — | Refresh token for gdrive. |
| `client_id` | string | No | — | Client id for gdrive. |
| `client_secret` | string | No | — | Client secret for gdrive. |
| `drive_id` | string | No | — | Shared drive (formerly Team Drive) id for gdrive. When set, gdrive resolves `root` inside this shared drive instead of the user's My Drive. |
| `scope` | string | No | — | OAuth 2.0 scope to request when obtaining Drive access tokens. Defaults to `https://www.googleapis.com/auth/drive`. |
| `credential` | string | No | — | Base64-encoded Google credentials JSON for OAuth 2.0 authentication. |
| `credential_path` | string | No | — | Local path to the Google credentials JSON file for OAuth 2.0 authentication. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_version`
- **Read**: `read`, `read_with_version`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete`, `delete_with_recursive`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `create_dir`
