# azdls — Azure Data Lake Storage

Category: Object Storage · Built-in (Cargo feature `services-azdls`)

[HTML](https://opendal.apache.org/services/azdls/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("azdls", [
    ("filesystem".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("filesystem", "...");
Operator operator = Operator.of("azdls", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "azdls",
    filesystem="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("azdls", {
  filesystem: "...",
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("azdls", {
  "filesystem" => "...",
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("azdls", opendal.OperatorOptions{
	"filesystem": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root of this backend. |
| `filesystem` | string | Yes | — | Filesystem name of this backend. |
| `endpoint` | string | No | — | Endpoint of this backend. |
| `account_name` | string | No | — | Account name of this backend. |
| `account_key` | string | No | — | Account key of this backend. - required for shared_key authentication |
| `client_secret` | string | No | — | client_secret The client secret of the service principal. - required for client_credentials authentication |
| `tenant_id` | string | No | — | tenant_id The tenant id of the service principal. - required for client_credentials authentication |
| `client_id` | string | No | — | client_id The client id of the service principal. - required for client_credentials authentication |
| `sas_token` | string | No | — | sas_token The shared access signature token. - required for sas authentication |
| `authority_host` | string | No | — | authority_host The authority host of the service principal. - required for client_credentials authentication - default value: `https://login.microsoftonline.com` |
| `enable_hns` | bool | No | — | Whether hierarchical namespace (HNS) is enabled for the storage account. When enabled, recursive deletion can use pagination to avoid timeouts on large directories. - default value: `false` |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_modified_since`, `stat_with_if_unmodified_since`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`
- **Write**: `write`, `write_can_multi`, `write_can_append`, `write_with_if_none_match`, `write_with_if_not_exists`, `write_with_user_metadata`
- **List**: `list`
- **Delete**: `delete`, `delete_with_recursive`, `delete_with_if_match`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `create_dir`
