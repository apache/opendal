# azblob — Azure Blob Storage

Category: Object Storage · Built-in (Cargo feature `services-azblob`)

[HTML](https://opendal.apache.org/services/azblob/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("azblob", [
    ("container".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("container", "...");
Operator operator = Operator.of("azblob", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "azblob",
    container="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("azblob", {
  container: "...",
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("azblob", {
  "container" => "...",
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("azblob", opendal.OperatorOptions{
	"container": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | The root of Azblob service backend. All operations will happen under this root. |
| `container` | string | Yes | — | The container name of Azblob service backend. |
| `endpoint` | string | No | — | The endpoint of Azblob service backend. Endpoint must be full uri, e.g. - Azblob: `https://accountname.blob.core.windows.net` - Azurite: `http://127.0.0.1:10000/devstoreaccount1` |
| `account_name` | string | No | — | The account name of Azblob service backend. |
| `account_key` | string | No | — | The account key of Azblob service backend. |
| `encryption_key` | string | No | — | The Base64-encoded AES-256 customer-provided encryption key. The key must decode to exactly 32 bytes. Building an operator returns `ConfigInvalid` for invalid Base64 or a different decoded length. |
| `encryption_key_sha256` | string | No | — | The encryption key sha256 of Azblob service backend. |
| `encryption_algorithm` | string | No | — | The encryption algorithm of Azblob service backend. |
| `sas_token` | string | No | — | The sas token of Azblob service backend. |
| `client_id` | string | No | — | The client id of the service principal for Microsoft Entra ID authentication. |
| `client_secret` | string | No | — | The client secret of the service principal for Microsoft Entra ID authentication. |
| `tenant_id` | string | No | — | The tenant id of the service principal for Microsoft Entra ID authentication. |
| `authority_host` | string | No | — | The authority host of the service principal for Microsoft Entra ID authentication. Defaults to `https://login.microsoftonline.com`. |
| `skip_signature` | bool | No | — | Skip signature will skip loading credentials and signing requests. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_modified_since`, `stat_with_if_unmodified_since`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_can_append`, `write_with_if_match`, `write_with_if_none_match`, `write_with_if_not_exists`, `write_with_user_metadata`, `write_with_checksum` (Standard Azure Blob endpoints (`https://<account>.blob.core.windows.net`)), `write_with_resume_token`
- **List**: `list`, `list_with_recursive`, `list_with_deleted`, `list_with_resume_token`
- **Delete**: `delete`, `delete_with_if_match`, `delete_with_if_none_match`, `delete_max_size` 256
- **Copy**: `copy`, `copy_with_if_not_exists`, `copy_with_if_match`, `copy_with_if_none_match`, `copy_can_multi`, `copy_multi_min_size` 1 B, `copy_multi_max_size` 4,000 MiB
- **Presign**: `presign_read` (Requires `sas_token`, a host-style endpoint with Shared Key, or explicit service principal credentials on a matching HTTPS Blob endpoint for reads, with `skip_signature` disabled), `presign_stat` (Requires `sas_token` or a host-style endpoint with `account_key` (and `account_name`), with `skip_signature` disabled), `presign_write` (Requires `sas_token` or a host-style endpoint with `account_key` (and `account_name`), with `skip_signature` disabled), `presign` (Requires `sas_token`, a host-style endpoint with Shared Key, or explicit service principal credentials on a matching HTTPS Blob endpoint for reads, with `skip_signature` disabled or Requires `sas_token` or a host-style endpoint with `account_key` (and `account_name`), with `skip_signature` disabled)
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `create_dir`
