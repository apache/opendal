A distributed file system that provides high-throughput access to application data.
Using [Native Rust HDFS client](https://github.com/Kimahriman/hdfs-native).

## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [x] create_dir
- [x] stat
- [x] read
- [x] write
- [x] write (if_not_exists)
- [x] delete
- [x] list
- [ ] copy
- [x] rename
- [x] rename (if_not_exists)
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

HDFS Native deletes a directory and its descendants in a single NameNode
request when `recursive(true)` is set. Deleting a non-empty directory without
this option returns an error. Deleting `/` targets the configured root. If the
configured root is the HDFS filesystem root, HDFS keeps it intact.

## Streaming writes

Pass `(reader, start..end)` as [`opendal_core::WriteInput`] to
`Operator::write` or `Operator::write_with`. For non-empty ranges, HDFS Native
opens the source and reads the first chunk before creating or overwriting the
destination file, then streams the exact range in order to the HDFS block
writer. Empty ranges skip opening the source and still create or truncate the
destination on `close()`. If the source fails with a temporary error after the
destination file is opened, `RetryLayer` reopens the source at the next unsent
byte. Keep the source unchanged until the write finishes.

HDFS Native writes directly to the destination path without staging and does
not support `abort`. A failure after opening the destination can leave an
unclosed or partial file.

## Configuration

Use [`crate::HdfsNativeConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

Each built service owns one `hdfs-native` client. The service creates the
client when it is built and reuses it for every operation. The client opens
NameNode connections, and authenticates them, on first use. DataNode
connections also belong to the client, and the client closes idle ones.

### Hadoop configuration

The client resolves each Hadoop property from the first of these sources that
sets it:

1. `options`.
2. The Hadoop configuration files in `config_dir`.
3. The Hadoop configuration files in `HADOOP_CONF_DIR`, when `config_dir` is
   unset.
4. The Hadoop configuration files in `$HADOOP_HOME/etc/hadoop`, when
   `config_dir` and `HADOOP_CONF_DIR` are unset.

The client reads files from only one directory, so `config_dir` replaces
`HADOOP_CONF_DIR` rather than adding to it.

### Identity

`hadoop.security.authentication` selects how the client authenticates.

| Authentication | NameNode caller |
| --- | --- |
| `simple` or unset | `user`, then `HADOOP_USER_NAME`, then the operating system user. |
| `kerberos` | The principal from `kerberos_principal`, or the default principal of the default credential cache. With `user`, or else `HADOOP_PROXY_USER`, the principal impersonates that user. |
| Either, with a token for the NameNode in `HADOOP_TOKEN_FILE_LOCATION` and no `kerberos_*` settings | The token's owner, when the NameNode accepts tokens. `user`, `HADOOP_USER_NAME` and `HADOOP_PROXY_USER` do not change the NameNode caller. With the `kms` features, the KMS still receives the user from the rows above. |

For an HA delegation token, set `name_node` to the logical nameservice
configured in Hadoop. For example, for a token with service `ha-hdfs:mycluster`,
use `hdfs://mycluster` or `default` when `fs.defaultFS` points to that URI.
With comma-separated NameNode addresses, OpenDAL currently uses the name
`nameservice` for the cluster. The client then looks for `ha-hdfs:nameservice`
and skips the `ha-hdfs:mycluster` token.

To use Kerberos, set `hadoop.security.authentication` to `kerberos`.
`kerberos_keytab` and `kerberos_cache` require `kerberos_principal`. With any
`kerberos_*` setting, building the service, for example through
`Operator::new`, fails with [`ErrorKind::ConfigInvalid`] when the effective
`hadoop.security.authentication` is unset or exactly `simple`. Other values
pass this check, and building does not connect to the cluster, so other
authentication problems surface on the first operation. To check the
authentication setting, building a service with `kerberos_*` settings reads the
Hadoop configuration files a second time.

With `kerberos_keytab`, the client requests tickets from the KDC when it first
connects. Without `kerberos_cache`, it keeps them in an in-memory credential
cache that belongs to this service, so services with different principals in
one process do not share tickets.

The Kerberos library reads `KRB5_CONFIG` and `KRB5CCNAME` for the whole
process.

These Hadoop properties control how the client authenticates the NameNode
connection:

| Property | Effect |
| --- | --- |
| `dfs.namenode.kerberos.principal` | With Kerberos, the principal that the NameNode must have. `_HOST` becomes the NameNode's hostname: the reverse DNS name of its address when a forward lookup confirms it, else the hostname in the address. When the property is unset, the client accepts the principal that the NameNode advertises if it matches `dfs.namenode.kerberos.principal.pattern` (default `*`). |
| `ipc.client.fallback-to-simple-auth-allowed` | With `kerberos` authentication, `true` lets the client connect to a NameNode that offers only simple authentication. The default is `false`. |
| `hadoop.rpc.protection` | The comma-separated protection levels that the client accepts: `authentication`, `integrity` and `privacy`. When the property is unset, the client accepts all three and prefers the strongest. Simple authentication requires `authentication` in this list. An unknown value makes every operation fail. |

```rust,no_run
use opendal_core::Operator;
use opendal_service_hdfs_native::HdfsNative;

# fn main() -> opendal_core::Result<()> {
let builder = HdfsNative::default()
    .name_node("hdfs://namenode.example.com:8020")
    .config_dir("/etc/hadoop/conf")
    .kerberos_principal("alice@EXAMPLE.COM")
    .kerberos_keytab("/etc/security/keytabs/alice.keytab");
let op = Operator::new(builder)?;
# Ok(())
# }
```

### New files and directories

The client applies the umask from `fs.permissions.umask-mode`, or else
`dfs.umaskmode`, to new files and directories. The default umask is `022`.
Directories, from `create_dir` or the missing parents that `rename` creates,
request mode `0777`. Files from `write` request mode `0666`. With the default
umask, directories get `0755` and files get `0644`.

A new file takes its block size from `dfs.blocksize`, or else `dfs.block.size`,
and its replication from `dfs.replication`. When the Hadoop configuration does
not set them, the NameNode's defaults apply.

Building the service fails with [`ErrorKind::ConfigInvalid`] when the umask,
block size or replication property holds a value that the client cannot parse.

## Encryption zones

Reading and writing files in HDFS encryption zones requires a Hadoop KMS client.
Enable one of these features on `opendal-service-hdfs-native`. Applications that
use the `opendal` facade add it as a direct dependency so Cargo unifies the
features:

| Feature | KMS transport |
| --- | --- |
| `kms` | `http://` only |
| `kms-rustls-tls` | Rustls with its default crypto provider |
| `kms-rustls-no-provider` | Rustls with the crypto provider the application installs |
| `kms-native-tls` | Platform TLS |

```shell
cargo add opendal --features services-hdfs-native
cargo add opendal-service-hdfs-native --features kms-rustls-tls
```

The KMS endpoint comes from `hadoop.security.key.provider.path`, set in
`core-site.xml` or in `options`. When the client configuration does not set
it, the client uses the KMS URI that the NameNode reports.
