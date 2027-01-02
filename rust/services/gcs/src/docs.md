## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [ ] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [x] copy
- [x] restore
- [ ] rename
- [x] presign

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

## Configuration

Use [`crate::GcsConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

## Presigned requests

Pass literal object names such as `reports/monthly report.txt` to
`presign_read`, `presign_stat`, and `presign_write`. OpenDAL percent-encodes the
object path before signing the GCS XML API request.

## Requester Pays

Set `user_project` to the project ID or number to bill for requests to Requester
Pays buckets. OpenDAL leaves it unset by default and never derives it from the
credentials, an ADC quota project, or the bucket's project.

```rust,no_run
use opendal_core::{Operator, Result};
use opendal_service_gcs::Gcs;

fn requester_pays() -> Result<Operator> {
    Operator::new(Gcs::default().bucket("data-bucket").user_project("billing-project"))
}
```

The caller needs `serviceusage.services.use` on the billing project and the
storage permissions for each operation. This setting does not grant permissions.
It also applies to ordinary buckets and can change which project pays their
request charges. It is a project identifier, not a billing account ID. Empty or
whitespace-only values return `ConfigInvalid` when building the service.

OpenDAL uses `userProject` for JSON API requests and `x-goog-user-project` for
XML API requests. XML multipart uploads include the header in every stage.
Resumable uploads select the billing project when creating the session; later
requests preserve the session URI returned by GCS. Presigned requests include
the billing header in their signature, and callers must send the returned
headers along with the URL.

See [Use Requester Pays](https://cloud.google.com/storage/docs/using-requester-pays).

## Streaming writes

Pass `(reader, start..end)` as [`opendal_core::WriteInput`] to `Operator::write`
or `Operator::write_with` to stream an exact range without buffering each chunk
in memory. Reader writes require a native target and an HTTP transport that
implements `fetch_stream`; otherwise, the write returns `Unsupported`.

Unconditional writes up to the effective `chunk` size (5 MiB by default, up to
5 GiB), including empty ranges, use the JSON API. Without object metadata or
`default_storage_class`, the writer streams one `uploadType=media` request.
With either option, it opens a resumable session and streams the data in
chunks of up to 8 MiB. Both paths return a JSON ETag that the caller can
pass to `if_match` on reads and stats.

Larger unconditional ranges use GCS XML multipart uploads (up to 10,000 parts).
The `concurrent` option controls how many parts stream in parallel.

Conditional writes (`if_not_exists`, `if_version_match`, `if_version_not_match`)
stream through the GCS JSON API: `if_not_exists` and `if_version_match` ranges up
to 8 MiB without metadata headers or `default_storage_class` use a single
idempotent `uploadType=media` insert, while `if_version_not_match`, larger
conditional writes, and conditional writes carrying metadata headers or
`default_storage_class` stream sequentially in 8 MiB resumable upload chunks
(`chunk` and `concurrent` are ignored).

Streamed writes reject `append`, `resume_token`, and write checksums before I/O.
Keep the source unchanged until the write completes. Retries and HTTP 307 or 308
redirects on XML and media uploads reopen the affected range; after a
cross-origin redirect, GCS omits credentials for the rest of the redirect chain
and rejects redirects carrying sensitive headers. Streamed unconditional
single-shot commits (`InsertObject`) and multipart commits
(`CompleteMultipartUpload`) still retry pre-dispatch failures (such as signing
errors and refused connections), pre-EOF source failures, redirects, and
explicit pre-commit HTTP 429 (`RateLimited`) rejections, while commits with an
unknown outcome (such as a lost response before headers arrive, a failed
response body read, a gateway 5xx error, or a canceled close) are marked
persistent and are not replayed by `RetryLayer`. Resumable uploads check
session status after a lost final reply. Conditional media uploads use
`X-Goog-Gcs-Idempotency-Token` for retries.

## CRC32C checksums

The authenticated default JSON endpoint verifies CRC32C before committing writes.
`WriteChecksum::Any` and `WriteChecksum::Fast` select CRC32C. `Algo` and `Expected`
accept CRC32C. Successful checksum writes return the verified digest in their
metadata. A mismatched expected digest returns `ChecksumMismatch`. Presigned
writes reject checksum intents.

Object stat metadata describes the stored bytes. Read metadata includes CRC32C
when the response covers the entire stored representation.

## Listing deleted objects

`deleted(true)` includes retained soft-deleted generations alongside live
objects. Add `versions(true)` to include readable noncurrent generations as
well. In a versioned bucket, deleting by name can leave a readable noncurrent
generation. It appears in version listings until it is soft-deleted or purged.

The option uses the authenticated default Google Cloud Storage JSON endpoint
and requires a bucket with a soft-delete policy. Without that policy, the list
returns the GCS request error. Soft-deleted objects that require a hierarchical
namespace restore token return `Unsupported`. Each listed soft-deleted object
has its generation and `is_deleted` flag. Listing does not determine its
`is_current` status.

## Restore

Restore uses the authenticated Google Cloud Storage JSON API. A path-only
restore leaves a live object unchanged. If the path is absent, it selects the
most recently deleted recoverable generation by comparing when generations
became noncurrent or soft-deleted. A concurrent writer that recreates the live
object wins the destination precondition.

A version-selected restore takes a GCS generation ID and creates a new live
object from that generation. `if_not_exists` applies a destination generation
precondition to both rewrite and soft-delete restoration. Restoring a
soft-deleted generation preserves the retained source. Recovery depends on
Object Versioning or Soft Delete and on the caller's object permissions.
Soft-deleted generations that require a hierarchical namespace restore token
return `Unsupported`.

## Options to authenticate to GCS

OpenDAL tries these sources in order.

1. Custom providers set with [`Self::credential_provider`], most recent call first.
2. An OAuth 2.0 access token set with `token`.
3. A base64-encoded JSON credential set with `credential`.
4. A JSON credential file set with `credential_path`.
5. [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials),
   including the [VM metadata server](https://cloud.google.com/docs/authentication/rest#metadata-server)
   on Google Cloud. Set `service_account` to select a non-default account on the metadata server.

Locally signed URLs and RS256 assertions for OAuth token exchange use the
service-account private key with RSA PKCS#1 v1.5 and SHA-256. Reqsign's
RustCrypto provider lacks this operation on `wasm32-unknown-unknown`. To use a
service-account key for these flows, run them on a native target or install a
process-wide provider that supports this operation on your Wasm target before
building the operator.

## Resuming a listing

Save the token returned by `Lister::resume_token()` and pass it to
`lister_with(path).resume_token(token)` to continue from the next entry.
Use the same bucket, root, path, limit, recursive and version settings.
Omit `start_after` when resuming. The checkpoint preserves the original
exclusion even though GCS includes the object at `startOffset`.

Listings with `deleted(true)` combine two streams and cannot be resumed.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_gcs::Gcs;

#[tokio::main]
async fn main() -> Result<()> {
    // create backend builder
    let mut builder = Gcs::default()
       // set the storage bucket for OpenDAL
       .bucket("test")
       // set the working directory root for GCS
       // all operations will happen within it
       .root("/path/to/dir")
       // set the credentials with service account
       .credential("service account JSON in base64")
       // set the predefined ACL for GCS
       .predefined_acl("publicRead")
       // set the default storage class for GCS
       .default_storage_class("STANDARD");

    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```
