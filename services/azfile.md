# azfile — Azure Files

Category: File Storage · Built-in (Cargo feature `services-azfile`)

[HTML](https://opendal.apache.org/services/azfile/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("azfile", [
    ("share_name".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("share_name", "...");
Operator operator = Operator.of("azfile", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "azfile",
    share_name="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("azfile", {
  share_name: "...",
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("azfile", {
  "share_name" => "...",
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("azfile", opendal.OperatorOptions{
	"share_name": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | The root path for azfile. |
| `endpoint` | string | No | — | The endpoint for azfile. |
| `share_name` | string | Yes | — | The share name for azfile. |
| `account_name` | string | No | — | The account name for azfile. |
| `account_key` | string | No | — | The account key for azfile. |
| `sas_token` | string | No | — | The sas token for azfile. |
| `client_id` | string | No | — | The client id of the service principal for Microsoft Entra ID authentication. |
| `client_secret` | string | No | — | The client secret of the service principal for Microsoft Entra ID authentication. |
| `tenant_id` | string | No | — | The tenant id of the service principal for Microsoft Entra ID authentication. |
| `authority_host` | string | No | — | The authority host of the service principal for Microsoft Entra ID authentication. Defaults to `https://login.microsoftonline.com`. |
| `skip_signature` | bool | No | — | Skip signature will skip loading credentials and signing requests. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`, `write_with_user_metadata`, `write_total_max_size` 4 MiB
- **List**: `list`
- **Delete**: `delete`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `rename_with_if_not_exists`, `create_dir`
