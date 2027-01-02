# cos — Tencent Cloud COS

Category: Object Storage · Built-in (Cargo feature `services-cos`)

[HTML](https://opendal.apache.org/services/cos/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("cos", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("cos", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "cos",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("cos", {
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("cos", {
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("cos", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root of this backend. |
| `endpoint` | string | No | — | Endpoint of this backend. |
| `secret_id` | string | No | — | Secret ID of this backend. |
| `secret_key` | string | No | — | Secret key of this backend. |
| `security_token` | string | No | — | Security token (a.k.a. session token) of this backend. This is used for temporary credentials issued by Tencent Cloud STS (e.g. `GetFederationToken` / `AssumeRole`). When `security_token` is provided, it will be used together with `secret_id` and `secret_key` to sign requests, and the `x-cos-security-token` header will be attached automatically by the signer. If this field is not set, OpenDAL will also fall back to reading the token from environment variables `TENCENTCLOUD_TOKEN`, `TENCENTCLOUD_SECURITY_TOKEN` or `QCLOUD_SECRET_TOKEN` (unless `disable_config_load` is enabled). |
| `bucket` | string | No | — | Bucket of this backend. |
| `disable_config_load` | bool | No | — | Disable config load so that opendal will not load config from |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_modified_since`, `stat_with_if_unmodified_since`, `stat_with_version`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`, `read_with_version`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_can_append`, `write_with_if_not_exists`, `write_with_user_metadata`, `write_with_checksum`, `write_multi_min_size` 1 MiB, `write_multi_max_size` 5 GiB
- **List**: `list`, `list_with_recursive`, `list_with_versions`, `list_with_deleted`
- **Delete**: `delete`, `delete_with_version`
- **Copy**: `copy`, `copy_with_if_not_exists`, `copy_with_source_version`, `copy_can_multi`, `copy_multi_min_size` 1 MiB, `copy_multi_max_size` 5 GiB
- **Presign**: `presign_read`, `presign_stat`, `presign_write`, `presign`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `restore`, `restore_with_version`, `create_dir`
