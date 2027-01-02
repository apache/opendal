# goosefs — Tencent Cloud GooseFS

Category: File Storage · Built-in (Cargo feature `services-goosefs`)

[HTML](https://opendal.apache.org/services/goosefs/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("goosefs", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("goosefs", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "goosefs",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("goosefs", {
});
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | Root path of this backend. All operations will happen under this root. Default to `/` if not set. |
| `master_addr` | string | No | — | Master address(es) in `host:port` format. For single master: `"10.0.0.1:9200"` For HA (comma-separated): `"10.0.0.1:9200,10.0.0.2:9200,10.0.0.3:9200"` Master addresses must not contain userinfo, queries, or fragments. When multiple addresses are provided, the client uses `PollingMasterInquireClient` to discover the Primary Master automatically. Resolution precedence at `build()` time (highest → lowest), following [goosefs-sdk `docs/CLIENT_CONFIGURATION.md`](https://github.com/Tencent/tencent-goosefs-rust-sdk/blob/main/docs/CLIENT_CONFIGURATION.md) §1: 1. `GOOSEFS_MASTER_ADDR` environment variable 2. `goosefs.master.rpc.addresses` / `goosefs.master.hostname` in `goosefs-site.properties` 3. This field (from the builder, the OpenDAL config map, or the URI authority of `goosefs://host:port/path`) A site file that declares masters therefore outranks this field: the file carries the deployment's whole HA master list, which a single URI authority cannot express. Set `GOOSEFS_MASTER_ADDR` to override a deployed site file for one process. `build()` fails with `ConfigInvalid` when **none** of the above supplies a master address. |
| `block_size` | integer | No | — | Block size in bytes for new files (default: 64 MiB). |
| `chunk_size` | integer | No | — | Chunk size in bytes for streaming RPCs (default: 1 MiB). |
| `write_type` | string | No | — | Default write type for new files. Supported values: `"must_cache"`, `"try_cache"`, `"cache_through"`, `"through"`, `"async_through"`. Matching is case-insensitive. `build()` fails with `ConfigInvalid` when the value is not one of these. Default: `"must_cache"`. |
| `auth_type` | string | No | — | Authentication type. Supported values: `"nosasl"`, `"simple"`. Default: `"simple"` — PLAIN SASL with username. `"nosasl"` — skip authentication entirely. |
| `auth_username` | string | No | — | Authentication username. Used in SIMPLE mode as the login identity. Default: current OS user (`$USER` / `$USERNAME`). |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_multi`, `write_with_if_not_exists`
- **List**: `list`
- **Delete**: `delete`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `rename_with_if_not_exists`, `create_dir`
