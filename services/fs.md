# fs — Local file system

Category: File Storage · Built-in (Cargo feature `services-fs`)

[HTML](https://opendal.apache.org/services/fs/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("fs", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("fs", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "fs",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("fs", {
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("fs", {
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("fs", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root dir for backend |
| `atomic_write_dir` | string | No | — | tmp dir for atomic write |
| `direct_io` | bool | No | — | Bypass the page cache for file reads and writes on Linux. Defaults to `false`. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_if_modified_since`, `read_with_if_unmodified_since`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_can_append` (When `direct_io` is disabled), `write_with_if_not_exists`, `write_with_user_metadata` (Unix only)
- **List**: `list`, `list_with_start_after`, `list_with_recursive`, `list_with_glob`
- **Delete**: `delete`, `delete_with_recursive`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `rename_with_if_not_exists` (Linux only), `create_dir`
