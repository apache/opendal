# swift — OpenStack Swift

Category: Object Storage · Built-in (Cargo feature `services-swift`)

[HTML](https://opendal.apache.org/services/swift/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("swift", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("swift", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "swift",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("swift", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("swift", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `endpoint` | string | No | — | The endpoint for Swift. With Keystone authentication, omitting it selects the public object-store endpoint from the service catalog. |
| `container` | string | No | — | The container for Swift. |
| `root` | string | No | — | The root for Swift. |
| `token` | string | No | — | A pre-issued Swift token. Used with an explicit Swift endpoint. |
| `auth_url` | string | No | — | The Keystone v3 identity URL, including the `/v3` path. |
| `username` | string | No | — | The Keystone v3 username. |
| `password` | string | No | — | The Keystone v3 password. |
| `user_domain_name` | string | No | — | The Keystone user domain name. Defaults to `Default`. |
| `project_name` | string | No | — | The Keystone project name for project-scoped authentication. |
| `project_domain_name` | string | No | — | The Keystone project domain name. Defaults to `Default`. |
| `temp_url_key` | string | No | — | The TempURL key for generating presigned URLs. This corresponds to the `X-Account-Meta-Temp-URL-Key` or `X-Container-Meta-Temp-URL-Key` header value configured on the Swift account or container. |
| `temp_url_hash_algorithm` | string | No | — | The hash algorithm for TempURL signing. Supported values: `sha1`, `sha256`, `sha512`. Defaults to `sha256`. The cluster must have the chosen algorithm in its `tempurl.allowed_digests` (check `GET /info`). |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_modified_since`, `stat_with_if_unmodified_since`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_with_user_metadata`, `write_multi_min_size` 5 MiB, `write_multi_max_size` 5 GiB
- **List**: `list`, `list_with_start_after`, `list_with_recursive`
- **Delete**: `delete`, `delete_max_size` 10,000
- **Copy**: `copy`
- **Presign**: `presign_read` (Requires `temp_url_key`), `presign_stat` (Requires `temp_url_key`), `presign_write` (Requires `temp_url_key`), `presign` (Requires `temp_url_key`)
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `create_dir`
