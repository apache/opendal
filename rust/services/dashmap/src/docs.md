## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [ ] create_dir
- [x] stat
- [x] read
- [x] write (if_not_exists)
- [x] delete
- [x] list
- [ ] copy
- [ ] rename
- [ ] presign

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

With `if_not_exists(true)`, Dashmap atomically creates the file when the writer
closes. If the file already exists, the write returns
[`opendal_core::ErrorKind::ConditionNotMatch`] and leaves the file unchanged.
This also applies to empty files.

## Configuration

Use [`crate::DashmapConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_dashmap::Dashmap;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builder = Dashmap::default()
        .root("/");

    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```
