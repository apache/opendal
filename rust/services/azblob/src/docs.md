## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [ ] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [x] copy
- [ ] rename
- [x] presign

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

Presigning requires `skip_signature` to be disabled. A pre-generated
`sas_token` or SharedKey credentials (`account_name` and `account_key`)
with a host-style endpoint support `presign_stat`, `presign_read`, and
`presign_write`. With Shared Key, presigned reads and stats honor
`override_content_type` and `override_cache_control` without changing the
stored blob metadata. Path-style endpoints such as Azurite
(`http://127.0.0.1:10000/<account>`) require a supplied `sas_token`.

With explicit `tenant_id`, `client_id`, and `client_secret`, `presign_read` can
use a read-only user delegation SAS for the requested blob. Use a host-style
HTTPS Blob endpoint whose first DNS label matches the storage account. The
service principal needs permission to obtain a user delegation key on the
account and read the blob. Set a positive expiration of at most seven days.
Response content-disposition overrides return `Unsupported` with user
delegation SAS. Supplied SAS and SharedKey credentials take precedence.

### Segmented copy

Segmented copy supports Shared Key, SAS, and Microsoft Entra bearer credentials.
With Entra, the copier uses the bearer token to authorize Azure to read the
source blob for each block. The identity needs read access to the source and
write access to the destination. Configure a trusted HTTPS Blob endpoint.
With bearer credentials, a plain HTTP endpoint returns `ConfigInvalid` before
the copier sends a block staging request.

### Soft-deleted blobs

Use `list_with(path).deleted(true)` to include soft-deleted blobs retained by
the storage account. The returned metadata marks those blobs with
`is_deleted() == true`. Ordinary listings exclude soft-deleted blobs. Azure
retains deleted blobs according to the account's blob soft-delete policy.
[Azure Blob Storage List Blobs](https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs)

When blob versioning is enabled, deleting a blob by name leaves its current
version available as a previous version. Azure lists previous versions and
snapshots through separate list options.
[Azure Blob soft-delete behavior](https://learn.microsoft.com/en-us/azure/storage/blobs/soft-delete-blob-overview)

### Streaming writes

Pass `(reader, start..end)` as [`opendal_core::WriteInput`] to `Operator::write`
or `Operator::write_with` to stream an exact range without buffering each chunk
in memory. Reader writes require a native target and an HTTP transport that
implements `fetch_stream`; otherwise, the write returns `Unsupported`.

Non-empty ranges are staged as uncommitted blocks with `PutBlock` (up to 4,000
MiB per block and 50,000 blocks per blob) and committed with `PutBlockList`, so
a source failure never modifies the target blob. Set `chunk` to split large
inputs into blocks and `concurrent` to stream multiple blocks in parallel.
Without `chunk`, a non-empty range is staged as one block (at most 4,000 MiB).
Empty ranges are written with a single empty `PutBlob`.

Streamed writes reject `append`, `resume_token`, and write checksums before I/O.
Keep the source unchanged until the write completes. Retries and HTTP 307 or 308
redirects reopen the affected range for staged `PutBlock` uploads under the same
block ID. Commit requests (`PutBlockList` and `PutBlob`) still retry explicit
pre-commit rejections such as HTTP 429 (`RateLimited`), while commits with an
unknown outcome (such as a lost response before headers arrive, a failed
response body read, a gateway error, or a canceled close) are marked persistent
and are not replayed by `RetryLayer`. After a cross-origin redirect, `azblob`
omits credentials for the rest of the redirect chain and rejects redirects that
would carry sensitive headers such as customer-provided encryption keys
(`x-ms-encryption-*`). Aborted or dropped non-empty writes leave uncommitted
blocks until Azure garbage-collects them after a week without a successful
Put Block or Put Block List on the blob.

### Resuming block uploads

Save updated checkpoints as the writer confirms contiguous staged blocks.
Reopen the same blob with matching options and replay the unchanged source
from `token.offset()`. The writer restores block IDs and sizes locally
without reading the block list. The resumed commit selects only uncommitted
blocks from the checkpoint and the new suffix. Other staged blocks are
ignored. A checkpoint for an already committed upload fails at commit.

Azure checks write conditions when committing the block list. Keep the
combined prefix and suffix within the 50,000-block limit. Append writes
cannot resume.

Aborting clears the local checkpoint. Azure has no per-session abort operation
and garbage collects uncommitted blocks after a week without a successful
Put Block or Put Block List on the blob.

### Write checksums

On standard Azure Blob endpoints (`https://<account>.blob.core.windows.net`),
`WriteChecksum::Any` and `WriteChecksum::Fast` enable transactional CRC64
verification for each data request, including block uploads and appends.
Write metadata leaves `Metadata::checksum()` empty because Azure verifies
individual requests. `WriteChecksum::Algo` and `WriteChecksum::Expected`
return `Unsupported` when opening a writer. Presigned writes do not support
checksum intents.

### Conditional delete

Use a concrete ETag for `if_none_match` on deletes. OpenDAL forwards the
supplied value in the `If-None-Match` header. In a 2026-08-27 test of Azure Blob
Storage's Delete Blob API with `x-ms-version: 2022-11-02`, a request with
`If-None-Match: *` returned HTTP 202 and deleted an existing blob. A control
request with the target blob's exact current ETag in `If-None-Match` returned
HTTP 412 (`ConditionNotMet`) and preserved the blob.
[OpenDAL #8176](https://github.com/apache/opendal/issues/8176)

## Configuration

Use [`crate::AzblobConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

An empty `account_name` or `account_key` is treated as unset. When the
endpoint identifies the storage account, OpenDAL can infer the name and use
a supplied key. Without a key, other configured or default credentials can
sign requests.

## Examples

This example works on [Azurite](https://github.com/Azure/Azurite) for local developments.

### Start local blob service

```shell
docker run -p 10000:10000 mcr.microsoft.com/azure-storage/azurite
az storage container create --name test --connection-string "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
```

### Init OpenDAL Operator

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_azblob::Azblob;

#[tokio::main]
async fn main() -> Result<()> {
    // Create azblob backend builder.
    let mut builder = Azblob::default()
        // Set the root for azblob, all operations will happen under this root.
        //
        // NOTE: the root must be absolute path.
        .root("/path/to/dir")
        // Set the container name, this is required.
        .container("test")
        // Set the endpoint, this is required.
        //
        // For examples:
        // - "http://127.0.0.1:10000/devstoreaccount1"
        // - "https://accountname.blob.core.windows.net"
        .endpoint("http://127.0.0.1:10000/devstoreaccount1")
        // Set the account_name and account_key.
        //
        // OpenDAL will try load credential from the env.
        // If credential not set and no valid credential in env, OpenDAL will
        // send request without signing like anonymous user.
        .account_name("devstoreaccount1")
        .account_key("Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==");

    // `Service` provides the low level APIs, we will use `Operator` normally.
    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```
