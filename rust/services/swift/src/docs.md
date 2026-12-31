## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [ ] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [x] copy
- [ ] ~~rename~~
- [x] presign (requires `temp_url_key`)

For a presigned read with a byte range, send the `Range` header from the
presigned request along with the TempURL.

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

## Streaming Writes

Pass `(reader, start..end)` as [`opendal_core::WriteInput`] to `Operator::write`
or `Operator::write_with` to stream an exact range. Reader writes require a
native target and an HTTP transport that implements `fetch_stream`. Otherwise,
the write returns `Unsupported`.

Swift sends one PUT for ranges up to the effective `chunk` size (5 MiB by
default), including empty ranges. For larger ranges, Swift streams each chunk
as a separate segment and commits a Static Large Object (SLO) manifest.
Set `concurrent` to upload several segments in parallel.

Keep the source stable until the write completes. For streamed object and
segment PUTs, retries and HTTP 307 or 308 redirects reopen the affected
range. After a cross-origin redirect on these PUTs, Swift omits
`X-Auth-Token` for the rest of the redirect chain. Swift buffers the SLO
manifest PUT separately.

## Configuration

Use [`crate::SwiftConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

Use `endpoint` and `token` with a pre-issued token. You can omit the token for
public objects or when you only need to presign requests for a known endpoint.

For Keystone v3, set `auth_url`, `username`, `password`, and `project_name`.
Both domain names default to `Default`. Set `endpoint` to choose the Swift
account URL explicitly, or omit it to use the public `object-store` endpoint
from Keystone's service catalog. OpenDAL loads and refreshes credentials as
operations need them.

[`Self::credential_provider`] overrides both authentication modes. Add
[`reqsign_openstack_keystone::DefaultCredentialProvider`] to the chain to use
standard OpenStack environment settings, including `OS_AUTH_TOKEN` and
`OS_STORAGE_URL`.

## Examples

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_swift::Swift;

#[tokio::main]
async fn main() -> Result<()> {
    // Create Swift backend builder
    let mut builder = Swift::default()
        // Set the root for swift, all operations will happen under this root
        .root("/path/to/dir")
        // set the endpoint of Swift backend
        .endpoint("https://openstack-controller.example.com:8080/v1/account")
        // set the container name of Swift workspace
        .container("container")
        // set the auth token for builder
        .token("token");

    let op: Operator = Operator::new(builder)?;

    Ok(())
}
```
