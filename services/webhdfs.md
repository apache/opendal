# webhdfs — Hadoop WebHDFS

Category: File Storage · Built-in (Cargo feature `services-webhdfs`)

[HTML](https://opendal.apache.org/services/webhdfs/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("webhdfs", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("webhdfs", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "webhdfs",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("webhdfs", {
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("webhdfs", {
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("webhdfs", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root for webhdfs. |
| `endpoint` | string | No | — | Endpoint for webhdfs. |
| `user_name` | string | No | — | Name of the user for webhdfs. |
| `delegation` | string | No | — | Delegation token for webhdfs. |
| `disable_list_batch` | bool | No | — | Disable batch listing |
| `atomic_write_dir` | string | No | — | atomic_write_dir of this backend |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_multi` (Requires `atomic_write_dir`), `write_can_append`
- **List**: `list`
- **Delete**: `delete`, `delete_with_recursive`
- **Hints**: `shared`, `dir_stat`
- **Other**: `create_dir`
