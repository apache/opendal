# hdfs-native — Hadoop HDFS (native)

Category: File Storage · Built-in (Cargo feature `services-hdfs-native`)

[HTML](https://opendal.apache.org/services/hdfs-native/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("hdfs-native", [
])?;
```

### Python

```python
import opendal

operator = opendal.Operator(
    "hdfs-native",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("hdfs-native", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("hdfs-native", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | work dir of this backend |
| `name_node` | string | No | — | NameNode or cluster that the client connects to. - `default`: use `fs.defaultFS` from the Hadoop configuration or `options`. - `hdfs://mycluster`: use a logical nameservice configured in Hadoop. For a delegation token issued to `ha-hdfs:mycluster`, use this URI or `default` if `fs.defaultFS` points to `hdfs://mycluster`. - `hdfs://127.0.0.1:9000`: connect to a single NameNode. - `hdfs://namenode1:9000,namenode2:9000`: connect to an HDFS HA cluster by its addresses. - `viewfs://mycluster`: use the ViewFS mount table `fs.viewfs.mounttable.mycluster.*` from the Hadoop configuration. |
| `options` | map | No | — | Hadoop configuration properties for the client, such as `dfs.client.socket-timeout`. These properties override the values from the Hadoop configuration files. See `config_dir` for the files the client reads. |
| `config_dir` | string | No | Example: `/etc/hadoop/conf` | Directory that contains the Hadoop configuration files. The client reads `core-site.xml`, `hdfs-site.xml`, `yarn-site.xml`, and `mapred-site.xml` from one directory: `config_dir` when it is set, otherwise `HADOOP_CONF_DIR`, otherwise `$HADOOP_HOME/etc/hadoop`. Setting `config_dir` stops the client from reading the files in `HADOOP_CONF_DIR` and `HADOOP_HOME`. Properties in `options` override the values from these files. Building the service fails with `ConfigInvalid` when `config_dir` is not a directory. |

### Credentials

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `user` | string | No | Example: `alice` | HDFS user that the client acts as. Without Kerberos, the NameNode accepts this name as the caller. When `user` is unset, the client uses `HADOOP_USER_NAME`, then the operating system user. With Kerberos, the authenticated principal impersonates this user. The cluster must allow the impersonation through its `hadoop.proxyuser.*` settings. When `user` is unset, the client uses `HADOOP_PROXY_USER`; when that is also unset, it acts as the principal. Without `kerberos_*` options, a token for the NameNode in `HADOOP_TOKEN_FILE_LOCATION` takes precedence when the NameNode accepts tokens. The NameNode then treats the token's owner as the caller, and `user` does not change it. |
| `kerberos_principal` | string | No | Example: `alice@EXAMPLE.COM` | Kerberos principal that the client authenticates as. Set `hadoop.security.authentication` to `kerberos` in `options` or in the Hadoop configuration files. With any `kerberos_*` option, building the service, for example through `Operator::new`, fails with `ConfigInvalid` when the effective value is unset or exactly `simple`, because the client would ignore the Kerberos settings and connect with simple authentication. Other values pass this check, and building does not connect to the cluster, so other authentication problems surface on the first operation. Without `kerberos_keytab` or `kerberos_cache`, the client looks up this principal's tickets in the default credential cache. When no `kerberos_*` option is set, a client with Kerberos authentication uses the default principal of the default credential cache, unless a token for the NameNode in `HADOOP_TOKEN_FILE_LOCATION` takes precedence. |
| `kerberos_keytab` | string | No | Example: `/etc/security/keytabs/alice.keytab` | Path to the keytab that the client obtains Kerberos tickets from. Requires `kerberos_principal`. The client keeps the tickets in an in-memory credential cache that belongs to this service, unless `kerberos_cache` is set. |
| `kerberos_cache` | string | No | Example: `FILE:/tmp/krb5cc_alice` | Kerberos credential cache that the client reads tickets from. Requires `kerberos_principal`. With `kerberos_keytab`, the client also stores the tickets it obtains from the keytab in this cache. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_can_append`, `write_with_if_not_exists`
- **List**: `list`
- **Delete**: `delete`, `delete_with_recursive`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `rename_with_if_not_exists`, `create_dir`
