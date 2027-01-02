# memory — In-memory storage

Category: File Storage · Built-in (always enabled)

[HTML](https://opendal.apache.org/services/memory/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("memory", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("memory", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "memory",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("memory", {
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("memory", {
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("memory", opendal.OperatorOptions{
})
```

### C

```c
#include "opendal.h"

opendal_operator_options *options = opendal_operator_options_new();
opendal_operator *op = NULL;
opendal_error *error = opendal_operator_new("memory", options, &op);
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
};
opendal::Operator op("memory", config);
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root of the backend. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_suffix`
- **Write**: `write`, `write_can_empty`, `write_with_if_not_exists`, `write_with_user_metadata`
- **List**: `list`, `list_with_start_after`, `list_with_recursive`
- **Delete**: `delete`, `delete_with_recursive`
- **Copy**: `copy`, `copy_with_if_not_exists`
- **Hints**: `file_and_dir_coexist`
- **Other**: `rename`, `rename_with_if_not_exists`, `create_dir`
