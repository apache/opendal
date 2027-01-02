# hf — Hugging Face Hub

Category: Cloud SaaS · Built-in (Cargo feature `services-hf`)

[HTML](https://opendal.apache.org/services/hf/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("hf", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("hf", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "hf",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("hf", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("hf", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `repo_type` | string | No | — | Repo type of this backend. Required. |
| `repo_id` | string | No | — | Repo id of this backend. This is required. |
| `revision` | string | No | — | Revision of this backend. Default is main. |
| `root` | string | No | — | Root of this backend. Can be "/path/to/dir". Default is "/". |
| `token` | string | No | — | Token of this backend. This is optional. |
| `endpoint` | string | No | — | Endpoint of the Hugging Face Hub. The default is `https://huggingface.co`. |
| `download_mode` | string | No | — | Download mode. Either `xet` (default) or `http`. When unset, the mode is resolved from the `HF_HUB_DISABLE_XET` environment variable: a non-empty value forces `http`, otherwise it defaults to `xet`. An explicit value here takes precedence. See <https://huggingface.co/docs/huggingface_hub/package_reference/environment_variables#hfhubdisablexet>. |
| `enable_resolve_cache` | bool | No | — | Enable caching of resolved HTTP download addresses and XET file metadata. Defaults to `false`. Set to `true` to share resolve results across readers on the same backend. Changed files may remain invisible while cached results are reused. A reader retains XET metadata or a supported HTTP redirect destination from its first read for its lifetime. Create a new reader to resolve the path again when this option is disabled. See [`HfBuilder::enable_resolve_cache`] for freshness semantics. |
| `disable_config_load` | bool | No | — | Disable loading config from the environment. When set, the service ignores `HF_ENDPOINT`, `HF_HUB_DISABLE_XET`, `HF_TOKEN`, `HF_TOKEN_PATH`, and the `token` file under `HF_HOME`, `$XDG_CACHE_HOME/huggingface` or `~/.cache/huggingface`. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write` (Requires `token`), `write_can_multi` (Requires `token`)
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete` (Requires `token`), `delete_max_size` 100 (Buckets only. Git-backed repositories delete each path individually.)
- **Hints**: `shared`, `file_and_dir_coexist` (Hugging Face buckets), `dir_stat` (Git-backed Hugging Face repositories)
