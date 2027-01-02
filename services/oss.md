# oss — Alibaba Cloud OSS

Category: Object Storage · Built-in (Cargo feature `services-oss`)

[HTML](https://opendal.apache.org/services/oss/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("oss", [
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
Operator operator = Operator.of("oss", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "oss",
    bucket="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("oss", {
  bucket: "...",
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("oss", {
  "bucket" => "...",
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("oss", opendal.OperatorOptions{
	"bucket": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root for oss. |
| `endpoint` | string | No | — | Endpoint for oss. |
| `presign_endpoint` | string | No | — | Presign endpoint for oss. |
| `bucket` | string | Yes | — | Bucket for oss. |
| `addressing_style` | string | No | — | Addressing style for oss. |
| `presign_addressing_style` | string | No | — | Pre sign addressing style for oss. |
| `server_side_encryption` | string | No | — | Server side encryption for oss. |
| `server_side_encryption_key_id` | string | No | — | Server side encryption key id for oss. |
| `skip_signature` | bool | No | — | Skip signature will skip loading credentials and signing requests. |
| `allow_anonymous` | bool | No | — | **Deprecated since 0.57.0.** Please use `skip_signature` instead of `allow_anonymous`. Allow anonymous for oss. |
| `disable_config_load` | bool | No | — | Disable loading credentials from ambient sources. This removes the environment provider and the OSS profile, Alibaba Cloud shared credentials, Alibaba Cloud CLI config, and `ALIBABA_CLOUD_CREDENTIALS_URI` sources. Explicit access keys, OIDC options that are all set on the builder, and the `role_arn` AssumeRole flow remain enabled, and ECS instance RAM role credentials keep loading from instance metadata. |
| `access_key_id` | string | No | — | Access key id for oss. - this field if it's `is_some` - env value: `ALIBABA_CLOUD_ACCESS_KEY_ID` |
| `access_key_secret` | string | No | — | Access key secret for oss. - this field if it's `is_some` - env value: `ALIBABA_CLOUD_ACCESS_KEY_SECRET` |
| `security_token` | string | No | — | `security_token` will be loaded from - this field if it's `is_some` - env value: `ALIBABA_CLOUD_SECURITY_TOKEN` |
| `role_arn` | string | No | — | If `role_arn` is set, we will use already known config as source credential to assume role with `role_arn`. - this field if it's `is_some` - env value: `ALIBABA_CLOUD_ROLE_ARN` |
| `role_session_name` | string | No | — | role_session_name for this backend. |
| `oidc_provider_arn` | string | No | — | `oidc_provider_arn` will be loaded from - this field if it's `is_some` - env value: `ALIBABA_CLOUD_OIDC_PROVIDER_ARN` |
| `oidc_token_file` | string | No | — | `oidc_token_file` will be loaded from - this field if it's `is_some` - env value: `ALIBABA_CLOUD_OIDC_TOKEN_FILE` |
| `sts_endpoint` | string | No | — | `sts_endpoint` will be loaded from - this field if it's `is_some` - env value: `ALIBABA_CLOUD_STS_ENDPOINT` |
| `external_id` | string | No | — | external_id for this backend. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_modified_since`, `stat_with_if_unmodified_since`, `stat_with_version`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`, `read_with_version`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_can_append`, `write_with_if_not_exists`, `write_with_user_metadata`, `write_with_checksum` (Standard OSS regional HTTPS endpoints for signed, non-append Any and Fast writes), `write_multi_min_size` 100 KiB, `write_multi_max_size` 5 GiB
- **List**: `list`, `list_with_start_after`, `list_with_recursive`, `list_with_versions`, `list_with_deleted`
- **Delete**: `delete`, `delete_with_version`, `delete_max_size` 1,000
- **Copy**: `copy`, `copy_can_multi`, `copy_multi_min_size` 100 KiB, `copy_multi_max_size` 5 GiB
- **Presign**: `presign_read`, `presign_stat`, `presign_write`, `presign`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `restore`, `restore_with_version`, `create_dir`
