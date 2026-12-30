## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [x] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [ ] copy
- [x] rename
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

## Rename

Rename reads the source value through the client, subject to
`max_decoding_message_size`. A single etcd transaction checks the source
revision, writes the destination with the source lease (if any), and deletes
the source. Rename overwrites an existing destination by default.
With `if_not_exists(true)`, the transaction also checks that the destination
is absent and returns `ConditionNotMatch` if it exists.

A concurrent source update returns a temporary `Conflict` that `RetryLayer`
can retry. If the transaction response is lost, the rename may already have
committed. `RetryLayer` does not retry transaction errors returned by the
service, though a `TimeoutLayer` applied before `RetryLayer` can still cause a
replay after an uncertain commit.

## Configuration

Use [`crate::EtcdConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

For server-authenticated TLS, configure an HTTPS endpoint and `ca_path`. The server certificate must be trusted by the supplied CA. For mutual TLS, also configure `cert_path` and `key_path`; these two paths must always be supplied together.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_etcd::Etcd;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builder = Etcd::default();

    // this will build a Operator accessing etcd which runs on http://127.0.0.1:2379
    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```
