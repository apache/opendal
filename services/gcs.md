# gcs — Google Cloud Storage

Category: Object Storage · Built-in (Cargo feature `services-gcs`)

[HTML](https://opendal.apache.org/services/gcs/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("gcs", [
    ("bucket".to_string(), "my-bucket".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("bucket", "my-bucket");
Operator operator = Operator.of("gcs", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "gcs",
    bucket="my-bucket",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("gcs", {
  bucket: "my-bucket",
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("gcs", {
  "bucket" => "my-bucket",
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("gcs", opendal.OperatorOptions{
	"bucket": "my-bucket",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | Default: `/` | root URI, all operations happens under `root` |
| `bucket` | string | Yes | Example: `my-bucket` | bucket name |
| `endpoint` | string | No | Default: `https://storage.googleapis.com` | endpoint URI of GCS service, default is `https://storage.googleapis.com` |
| `scope` | string | No | — | Scope for gcs. |

### Credentials

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `service_account` | string | No | — | Service Account for gcs. |
| `credential` | string | No | — | Credentials string for GCS service OAuth2 authentication. |
| `credential_path` | string | No | — | Local path to credentials file for GCS service OAuth2 authentication. |
| `skip_signature` | bool | No | — | Skip signature will skip loading credentials and signing requests. |
| `disable_vm_metadata` | bool | No | — | Disable attempting to load credentials from the GCE metadata server when running within Google Cloud. |
| `disable_config_load` | bool | No | — | Disable loading configuration from the environment. |
| `token` | string | No | — | A Google Cloud OAuth2 token. Takes precedence over `credential` and `credential_path`. |

### Behavior

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `user_project` | string | No | — | Project ID or number billed for requests, including Requester Pays access. Defaults to unset. This project is independent of the credentials and bucket projects. Supplying it can also bill requests to ordinary buckets. Empty or whitespace-only values return `ConfigInvalid` when building. |
| `predefined_acl` | string | No | — | The predefined acl for GCS. |
| `default_storage_class` | string | No | — | The default storage class used by gcs. |

### Deprecated

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `allow_anonymous` | bool | No | — | **Deprecated since 0.57.0.** Please use `skip_signature` instead of `allow_anonymous`. Allow opendal to send requests without signing when credentials are not loaded. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_version_match`, `stat_with_if_version_not_match`, `stat_with_version`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_version_match`, `read_with_if_version_not_match`, `read_with_version`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_with_if_version_match`, `write_with_if_version_not_match`, `write_with_if_not_exists`, `write_with_user_metadata`, `write_with_checksum` (Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled), `write_with_resume_token`, `write_multi_min_size` 5 MiB, `write_multi_max_size` 5 GiB
- **List**: `list`, `list_with_start_after`, `list_with_recursive`, `list_with_versions`, `list_with_deleted` (Requires a bucket with a soft-delete policy at the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled. Entries requiring a hierarchical namespace restore token are unsupported), `list_with_resume_token`
- **Delete**: `delete`, `delete_with_version`, `delete_with_if_version_match`, `delete_with_if_version_not_match`, `delete_max_size` 100
- **Copy**: `copy`, `copy_with_if_version_match`, `copy_with_if_version_not_match`, `copy_with_source_version`, `copy_can_multi`, `copy_multi_min_size` 1 MiB, `copy_multi_max_size` ~8 EiB
- **Compose**: `compose`, `compose_with_user_metadata`, `compose_with_if_version_match`, `compose_with_if_not_exists`, `compose_with_source_version`
- **Presign**: `presign_read`, `presign_stat`, `presign_write`, `presign`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `restore` (Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled), `restore_with_version` (Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled), `restore_with_if_not_exists` (Requires the default endpoint (`https://storage.googleapis.com`) with `skip_signature` and `allow_anonymous` disabled), `create_dir`
