# obs — Huawei Cloud OBS

Category: Object Storage · Built-in (Cargo feature `services-obs`)

[HTML](https://opendal.apache.org/services/obs/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("obs", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("obs", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "obs",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("obs", {
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("obs", {
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("obs", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root for obs. |
| `endpoint` | string | No | — | Endpoint for obs. |
| `access_key_id` | string | No | — | Access key id for obs. |
| `secret_access_key` | string | No | — | Secret access key for obs. |
| `security_token` | string | No | — | Security token (a.k.a. session token) for obs. Temporary credentials sign with `access_key_id`, `secret_access_key` and this token, and the signer attaches the token as the `x-obs-security-token` header. If this field is not set, OpenDAL reads the token from the environment variable `HUAWEI_CLOUD_SECURITY_TOKEN` (unless `disable_config_load` is enabled). |
| `bucket` | string | No | — | Bucket for obs. |
| `disable_config_load` | bool | No | — | Disable config load so that opendal will not load config from environment. For examples: - envs like `HUAWEI_CLOUD_ACCESS_KEY_ID` |
| `skip_signature` | bool | No | — | Skip signature will skip loading credentials and signing requests. |

### Behavior

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `enable_virtual_host_style` | bool | No | — | Enable virtual host style so that OpenDAL addresses the bucket as `{bucket}.{endpoint}` and signs with `/bucket/object` as CanonicalizedResource. By default, only Huawei public OBS hostnames (`obs.*.myhuaweicloud.com` / `obs.*.huawei.com`) use that mode. Every other endpoint is treated as a bucket-bound custom domain (CNAME), which signs with the endpoint host as the bucket name. Set this to `true` for an ordinary internal or third-party OBS service endpoint where the bucket is configured separately (see #8321). The endpoint host must resolve in DNS as `{bucket}.{endpoint host}`. Virtual host style therefore cannot address a literal IP endpoint, which Huawei's SDKs keep on path-style addressing, and the endpoint's port and path are not part of the signed host. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_can_append`, `write_with_user_metadata`, `write_multi_min_size` 5 MiB, `write_multi_max_size` 5 GiB
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete`
- **Copy**: `copy`
- **Presign**: `presign_read`, `presign_stat`, `presign_write`, `presign`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `create_dir`
