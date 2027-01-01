## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [x] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [ ] copy
- [ ] rename
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

## Streaming writes

Pass `(reader, start..end)` as [`opendal_core::WriteInput`] to
`Operator::write` or `Operator::write_with`. FTP streams the exact range over
one data connection to a temporary file, then renames it to the destination.
If the source fails with a temporary error, `RetryLayer` reopens it at the
next unsent byte. Keep the source unchanged until the write finishes.

FTP holds a destination connection while reading the source. A server that
closes idle data connections can interrupt the write if the source stalls.

## Configuration

Use [`crate::FtpConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_ftp::Ftp;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builder = Ftp::default()
        .endpoint("127.0.0.1");

    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```
