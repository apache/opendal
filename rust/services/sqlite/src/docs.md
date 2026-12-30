## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [x] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [ ] list
- [ ] copy
- [x] rename
- [ ] presign

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

Rename moves a file within the configured table in a single transaction and
replaces an existing destination by default. With
`rename_with(...).if_not_exists(true)`, an existing destination causes
`ConditionNotMatch` and both files remain unchanged.

SQLite can store a file and a directory with the same name. Use `stat("d")`
or `exists("d")` to check the file and `stat("d/")` or `exists("d/")` to check
the directory, including directories implied by child keys.

Deleting a directory path returns `ErrorKind::Unexpected` when child keys exist
under that directory, leaving existing entries intact.

## Configuration

Use [`crate::SqliteConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction. The configured key
field must be a primary key or have a unique constraint.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_sqlite::Sqlite;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builder = Sqlite::default()
        .root("/")
        .connection_string("file//abc.db")
        .table("your_table")
        // key field type in the table should be compatible with Rust's &str like text
        // and must have a PRIMARY KEY or UNIQUE constraint so writes can update it
        .key_field("key")
        // value field type in the table should be compatible with Rust's Vec<u8> like bytea
        .value_field("value");

    let op = Operator::new(builder)?;
    Ok(())
}
```
