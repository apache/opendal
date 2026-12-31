## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [ ] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [x] copy
- [x] rename
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

Copy and rename require an InnoDB table with a primary key or unique constraint
on the key field. Both operations replace an existing destination in a single
transaction by default. With `copy_with(...).if_not_exists(true)` or
`rename_with(...).if_not_exists(true)`, an existing destination returns
`ConditionNotMatch` and both files remain unchanged.

The key field's collation determines whether distinct paths identify the same
row. In that case, an unconditional copy returns `IsSameFile`. If another
transaction creates the destination during an unconditional insert, copy
returns a temporary error so a retry layer can replay the operation.

Copy preserves the source and returns the destination's byte length. After
checking the destination condition, copy rejects a NULL source value with
`Unexpected`. Copy does not support table triggers that modify the configured
key or value column.

## Configuration

Use [`crate::MysqlConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_mysql::Mysql;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builder = Mysql::default()
        .root("/")
        .connection_string("mysql://you_username:your_password@127.0.0.1:5432/your_database")
        .table("your_table")
        // key field type in the table should be compatible with Rust's &str like text
        .key_field("key")
        // value field type in the table should be compatible with Rust's Vec<u8> like bytea
        .value_field("value");

    let op = Operator::new(builder)?;
    Ok(())
}
```
