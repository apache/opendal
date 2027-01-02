# tos — Volcengine TOS

Category: Object Storage · Built-in (Cargo feature `services-tos`)

[HTML](https://opendal.apache.org/services/tos/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("tos", [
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
Operator operator = Operator.of("tos", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "tos",
    bucket="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("tos", {
  bucket: "...",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("tos", opendal.OperatorOptions{
	"bucket": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root of this backend. All operations will happen under this root. default to `/` if not set. |
| `bucket` | string | Yes | — | bucket name of this backend. required. |
| `endpoint` | string | No | — | The TOS endpoint. Requests and presigned URLs use HTTPS by default, including when the endpoint omits the scheme. An explicit `http://` uses plaintext HTTP. To keep TLS, change `http://` to `https://` before upgrading to Rust 0.61. |
| `region` | string | No | — | Region represent the signing region of this endpoint. Required if endpoint is not provided. - If region is set, we will take user's input first. - If not, we will try to load it from environment. - If still not set, default to `cn-beijing`. |
| `access_key_id` | string | No | — | access_key_id of this backend. - If access_key_id is set, we will take user's input first. - If not, we will try to load it from environment. |
| `secret_access_key` | string | No | — | secret_access_key of this backend. - If secret_access_key is set, we will take user's input first. - If not, we will try to load it from environment. |
| `security_token` | string | No | — | security_token of this backend. This token will expire after sometime, it's recommended to set security_token by hand. |
| `disable_config_load` | bool | No | — | Disable config load so that opendal will not load config from environment. For examples: - envs like `VOLCENGINE_ACCESS_KEY_ID` |
| `skip_signature` | bool | No | — | Skip signature will skip loading credentials and signing requests. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_modified_since`, `stat_with_if_unmodified_since`, `stat_with_version`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`, `read_with_version`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_with_if_match`, `write_with_if_not_exists`, `write_with_user_metadata`, `write_with_checksum` (When `skip_signature` is disabled), `write_multi_min_size` 5 MiB, `write_multi_max_size` 5 GiB
- **List**: `list`, `list_with_start_after`, `list_with_recursive`, `list_with_versions`, `list_with_deleted`
- **Delete**: `delete`, `delete_with_version`, `delete_max_size` 1,000
- **Copy**: `copy`, `copy_can_multi`, `copy_multi_min_size` 5 MiB, `copy_multi_max_size` 5 GiB
- **Presign**: `presign_read`, `presign_stat`, `presign_write`, `presign_delete`, `presign`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `restore`, `restore_with_version`, `create_dir`
