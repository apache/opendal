# github — GitHub

Category: Cloud SaaS · Built-in (Cargo feature `services-github`)

[HTML](https://opendal.apache.org/services/github/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("github", [
    ("owner".to_string(), "...".to_string()),
    ("repo".to_string(), "...".to_string()),
])?;
```

### Python

```python
import opendal

operator = opendal.Operator(
    "github",
    owner="...",
    repo="...",
)
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("github", opendal.OperatorOptions{
	"owner": "...",
	"repo": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root of this backend. All operations will happen under this root. |
| `token` | string | No | — | GitHub access_token. optional. If not provided, the backend will only support read operations for public repositories. And rate limit will be limited to 60 requests per hour. |
| `owner` | string | Yes | — | GitHub repo owner. required. |
| `repo` | string | Yes | — | GitHub repo name. required. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_if_none_match`, `read_with_suffix`
- **Write**: `write`, `write_can_empty`
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete`, `delete_with_if_match`
- **Hints**: `shared`, `dir_stat`
- **Other**: `create_dir`
