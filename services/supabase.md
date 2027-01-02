# supabase — Supabase Storage

Category: Object Storage · Built-in (Cargo feature `services-s3`)

[HTML](https://opendal.apache.org/services/supabase/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

These examples target Rust 0.61 (upcoming) and corresponding binding builds. In Rust 0.60, enable `services-supabase`.

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("supabase", [
    ("bucket".to_string(), "example-bucket".to_string()),
    ("project_ref".to_string(), "example-project".to_string()),
    ("region".to_string(), "us-west-1".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("bucket", "example-bucket");
config.put("project_ref", "example-project");
config.put("region", "us-west-1");
Operator operator = Operator.of("supabase", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "supabase",
    bucket="example-bucket",
    project_ref="example-project",
    region="us-west-1",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("supabase", {
  bucket: "example-bucket",
  project_ref: "example-project",
  region: "us-west-1",
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("supabase", {
  "bucket" => "example-bucket",
  "project_ref" => "example-project",
  "region" => "us-west-1",
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("supabase", opendal.OperatorOptions{
	"bucket": "example-bucket",
	"project_ref": "example-project",
	"region": "us-west-1",
})
```

### C

```c
#include "opendal.h"

opendal_operator_options *options = opendal_operator_options_new();
opendal_operator_options_set(options, "bucket", "example-bucket");
opendal_operator_options_set(options, "project_ref", "example-project");
opendal_operator_options_set(options, "region", "us-west-1");
opendal_operator *op = NULL;
opendal_error *error = opendal_operator_new("supabase", options, &op);
opendal_operator_options_free(options);
if (error != NULL) {
    /* ... handle the error ... */
    opendal_error_free(error);
} else {
    /* ... use op ... */
    opendal_operator_free(op);
}
```

### C++

```cpp
#include "opendal.hpp"

std::unordered_map<std::string, std::string> config{
    {"bucket", "example-bucket"},
    {"project_ref", "example-project"},
    {"region", "us-west-1"},
};
opendal::Operator op("supabase", config);
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | Default: `/` | Root within the bucket. The default is `/`. |
| `bucket` | string | Yes | Example: `example-bucket` | Bucket name. |
| `project_ref` | string | No | Example: `example-project` | Supabase project reference. Required unless `endpoint` is set. |
| `region` | string | Yes | Example: `us-west-1` | Region from the project’s S3 settings, used for signing. |
| `endpoint` | string | No | — | Explicit HTTP(S) base endpoint. The default is `https://<project_ref>.storage.supabase.co/storage/v1/s3`. |

### Credentials

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `access_key_id` | string | No | — | Access key ID. Set this field together with `secret_access_key`. |
| `secret_access_key` | string | No | — | Secret access key. Set this field together with `access_key_id`. |
| `session_token` | string | No | — | User JWT for Supabase session authentication. Requires `access_key_id` and `secret_access_key`. |
| `disable_config_load` | bool | No | Default: `false` | Disable loading credentials from AWS environment variables and shared profile files. Set both `access_key_id` and `secret_access_key` when enabled. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_modified_since`, `stat_with_if_unmodified_since`, `stat_with_version` (Standard S3 buckets (not S3 Express One Zone))
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`, `read_with_version` (Standard S3 buckets (not S3 Express One Zone)), `read_with_suffix`
- **Write**: `write`, `write_can_multi` (When `checksum_algorithm` is not `md5`), `write_can_empty`, `write_can_append`, `write_can_copy_from` (When `checksum_algorithm` is not set), `write_with_if_match`, `write_with_if_not_exists`, `write_with_user_metadata`, `write_with_resume_token` (When `checksum_algorithm` is not `md5`), `write_multi_min_size` 5 MiB, `write_multi_max_size` 5 GiB, `write_total_max_size` 50,000 GiB
- **List**: `list`, `list_with_start_after` (Standard S3 buckets (not S3 Express One Zone)), `list_with_recursive` (Standard S3 buckets (not S3 Express One Zone)), `list_with_versions` (Standard S3 buckets (not S3 Express One Zone)), `list_with_deleted` (Standard S3 buckets (not S3 Express One Zone))
- **Delete**: `delete`, `delete_with_version` (Standard S3 buckets (not S3 Express One Zone)), `delete_with_if_match`, `delete_max_size` 1,000
- **Copy**: `copy`, `copy_with_if_not_exists`, `copy_with_if_match`, `copy_with_source_version` (Standard S3 buckets (not S3 Express One Zone)), `copy_with_user_metadata`, `copy_with_replace_metadata`, `copy_can_multi`, `copy_multi_min_size` 5 MiB, `copy_multi_max_size` 5 GiB
- **Presign**: `presign_read`, `presign_stat`, `presign_write`, `presign_delete`, `presign`
- **Hints**: `shared`, `file_and_dir_coexist`
- **Other**: `restore` (Standard S3 buckets (not S3 Express One Zone)), `restore_with_version` (Standard S3 buckets (not S3 Express One Zone)), `restore_with_if_not_exists` (Standard S3 buckets (not S3 Express One Zone)), `create_dir`
