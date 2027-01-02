# http — HTTP and HTTPS

Category: Protocols · Built-in (Cargo feature `services-http`)

[HTML](https://opendal.apache.org/services/http/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("http", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("http", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "http",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("http", {
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("http", {
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("http", opendal.OperatorOptions{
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

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`, `stat_with_if_match`, `stat_with_if_none_match`, `stat_with_if_modified_since`, `stat_with_if_unmodified_since`
- **Read**: `read`, `read_with_if_match`, `read_with_if_none_match`, `read_with_if_modified_since`, `read_with_if_unmodified_since`, `read_with_suffix`
- **Presign**: `presign_read` (Anonymous only (no credentials configured)), `presign_stat` (Anonymous only (no credentials configured)), `presign` (Anonymous only (no credentials configured))
- **Hints**: `shared`
