# remotestorage — remoteStorage

Category: Protocols · Built-in (Cargo feature `services-remotestorage`)

[HTML](https://opendal.apache.org/services/remotestorage/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("remotestorage", [
    ("endpoint".to_string(), "https://storage.example.com/alice".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("endpoint", "https://storage.example.com/alice");
Operator operator = Operator.of("remotestorage", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "remotestorage",
    endpoint="https://storage.example.com/alice",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("remotestorage", {
  endpoint: "https://storage.example.com/alice",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("remotestorage", opendal.OperatorOptions{
	"endpoint": "https://storage.example.com/alice",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `endpoint` | string | Yes | Example: `https://storage.example.com/alice` | Storage root URL of the user's account, as published in the `href` of the user's WebFinger `remotestorage` link. For example: `https://storage.example.com/alice` This field is required. |
| `token` | string | No | — | OAuth bearer token granted by the user's storage server. |
| `root` | string | No | — | Root path inside the storage, for example `/documents/`. |
| `origin` | string | No | — | Origin of the application the token was granted to, sent as the `Origin` header on every request. Set this when the server binds tokens to the origin of the application's `redirect_uri`, as armadietto does. For example: `https://app.example.com` |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_if_none_match`, `read_with_suffix`
- **Write**: `write`, `write_can_empty`
- **List**: `list`
- **Delete**: `delete`
- **Hints**: `shared`, `dir_stat`
