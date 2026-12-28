## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [ ] ~~create_dir~~
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [x] copy
- [ ] ~~rename~~
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

## Notes

- **Gateway redirects.** AIStore gateways redirect single-object datapath requests (`GET`, `HEAD`, `PUT`, `DELETE`, `COPY`) to storage target nodes via HTTP `301` or `307` redirects. Clients must be able to reach both the configured gateway `endpoint` and the advertised public addresses of storage targets in the AIStore cluster.
- **Bucket providers and namespaces.** By default `provider` targets native `ais` buckets. Set `provider` (`aws`, `gcp`, `azure`, `oci`) and optional `namespace` (`#ns` or `@uuid#ns`) to address remote or namespaced buckets cached by AIStore.
- **Folders.** AIStore stores flat object keys and rejects object names ending in `/`. Virtual folders exist while they contain at least one object; `stat` on an empty or missing folder returns `NotFound`, and deleting a folder path succeeds without sending a request.
- **Listing.** `list_with_start_after` is not advertised because AIStore only supports `start_after` for native `ais`, `aws`, and `gcp` providers and rejects it for other remote bucket providers.
- **Custom metadata.** OpenDAL `user_metadata` entries are persisted in AIStore's `Ais-Custom-Md` header under the `opendal-user-meta-` key prefix. Keys and values cannot contain `=`.

## Configuration

Use [`crate::AistoreConfig`] for serializable configuration and this builder's methods for direct construction.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_aistore::Aistore;

#[tokio::main]
async fn main() -> Result<()> {
    let builder = Aistore::default()
        .endpoint("http://127.0.0.1:8080")
        .bucket("datasets")
        .provider("ais")
        .root("/train/");

    let op: Operator = Operator::new(builder)?;
    let _ = op;
    Ok(())
}
```
