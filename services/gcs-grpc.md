# gcs-grpc — Google Cloud Storage (gRPC)

Category: Object Storage · Built-in (Cargo feature `services-gcs-grpc`)

[HTML](https://opendal.apache.org/services/gcs-grpc/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("gcs-grpc", [
    ("bucket".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("bucket", "...");
Operator operator = Operator.of("gcs-grpc", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "gcs-grpc",
    bucket="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("gcs-grpc", {
  bucket: "...",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("gcs-grpc", opendal.OperatorOptions{
	"bucket": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root path for all operations. |
| `bucket` | string | Yes | — | Bucket name. |
| `endpoint` | string | No | — | gRPC endpoint. |
| `scope` | string | No | — | OAuth 2.0 scope. |
| `service_account` | string | No | — | Service account used by the GCE metadata server. |
| `credential` | string | No | — | Base64-encoded service account credential. |
| `credential_path` | string | No | — | Path to a service account credential file. |
| `skip_signature` | bool | No | — | Send requests without authentication. |
| `disable_vm_metadata` | bool | No | — | Disable the GCE metadata credential provider. |
| `disable_config_load` | bool | No | — | Disable environment and well-known credential loading. |
| `token` | string | No | — | OAuth 2.0 access token. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_version`
- **Read**: `read`, `read_with_version`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_with_if_not_exists`, `write_with_user_metadata`, `write_with_checksum` (Requires authenticated writes to the default gRPC endpoint (`https://storage.googleapis.com`))
- **List**: `list`, `list_with_start_after`, `list_with_recursive`
- **Delete**: `delete`, `delete_with_version`
- **Copy**: `copy`, `copy_with_if_not_exists`, `copy_with_source_version`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `create_dir`
