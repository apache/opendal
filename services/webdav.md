# webdav — WebDAV

Category: Protocols · Built-in (Cargo feature `services-webdav`)

[HTML](https://opendal.apache.org/services/webdav/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("webdav", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("webdav", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "webdav",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("webdav", {
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("webdav", {
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("webdav", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `endpoint` | string | No | — | endpoint of this backend |
| `username` | string | No | — | username of this backend |
| `password` | string | No | — | password of this backend |
| `token` | string | No | — | token of this backend |
| `root` | string | No | — | root of this backend |
| `disable_create_dir` | bool | No | — | Disable automatic parent directory creation before writing files. By default, OpenDAL checks for parent directories using `PROPFIND` and creates missing directories using `MKCOL` before writing files. Enable this option to skip those checks and `MKCOL` calls for servers such as `bazel-remote`. Explicit `create_dir` calls are unaffected. Default: `false` |
| `disable_depth_infinity` | bool | No | — | Disable native recursive listing with WebDAV's `Depth: infinity`. Set this to `true` for servers that reject or ignore infinity depth. With capability simulation enabled, OpenDAL walks the directory tree using `Depth: 1` requests instead. The default is `false`. |
| `user_metadata_prefix` | string | No | — | The XML namespace prefix for user metadata properties. This prefix is used in PROPPATCH/PROPFIND XML requests. Different servers may require different prefixes. Default: "opendal" |
| `user_metadata_uri` | string | No | — | The XML namespace URI for user metadata properties. This URI uniquely identifies the namespace for custom properties. Different servers may require different namespace URIs. For example, Nextcloud might work better with its own namespace. Default: `https://opendal.apache.org/ns` |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`, `read_with_suffix`
- **Write**: `write`, `write_can_empty`, `write_with_if_match`, `write_with_if_none_match`, `write_with_if_not_exists`, `write_with_user_metadata`
- **List**: `list`, `list_with_recursive` (When `disable_depth_infinity` is disabled)
- **Delete**: `delete`, `delete_with_recursive`, `delete_with_if_match`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `rename_with_if_not_exists`, `create_dir`
