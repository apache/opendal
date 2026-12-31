## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [x] create_dir
- [x] stat
- [x] read
- [x] read_with_version
- [x] write
- [x] delete
- [x] list
- [x] copy
- [x] rename
- [ ] presign

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

## Behavior Notes

Google Drive allows duplicate file or directory names under the same parent.
When multiple entries match the same path, OpenDAL resolves the most recently
modified match, falling back to the newer creation time if needed.

Concurrent directory creation through an operator and its clones reuses work for shared ancestors and allows independent paths to progress concurrently.

### Binary file revisions

For binary files, `stat` exposes the `headRevisionId` when Drive provides it.
Pass that ID to `stat_with(path).version(id)` or `read_with(path).version(id)`
to select the revision. Version-selected stat returns the revision’s content
length, MIME type, last-modified timestamp, and ID from Drive.

Drive can purge older revisions and may require a revision to be marked Keep
Forever before allowing its download. A missing revision returns `NotFound`.
A download that Drive denies with HTTP 403 returns `PermissionDenied`.

### Resumable uploads and retries

Uploads up to 4 MiB use one request. Larger uploads use sequential resumable
uploads with 4 MiB chunks.

To retry temporary upload errors, enable `layers-retry` and add
[`RetryLayer`](https://docs.rs/opendal-layer-retry/latest/opendal_layer_retry/struct.RetryLayer.html)
before creating the writer:

```rust,ignore
use opendal::layers::RetryLayer;

let op = op.layer(RetryLayer::new());
let mut writer = op.writer("video.mp4").await?;
writer.write(chunk).await?; // Repeat for each input chunk.
writer.close().await?;
```

Retries reuse the session for resumable uploads and resend single-request uploads
in full. Sessions cannot be recovered after the writer is dropped or the process
exits; expired sessions return an error.

## Configuration

Use [`crate::GdriveConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

### Authentication

Enable the Google Drive API and authorize the identity for the Drive operations
it will perform. OpenDAL selects the first configured source in this order.

1. A custom Google credential provider supplied through [`Self::credential_provider`].
2. An explicit `access_token` or `refresh_token`. Set only one of the two.
   Provide both `client_id` and `client_secret` with a refresh token so OpenDAL
   can renew the access token. Obtain the refresh token with the
   [Google OAuth 2.0 flow](https://developers.google.com/identity/protocols/oauth2/).
3. A Google credentials JSON document, supplied as base64 in `credential`
   or as a local file in `credential_path`. The inline credential takes
   precedence when both fields are set. Credential files require a native target.
4. Google Application Default Credentials (ADC). On native targets, Reqsign
   looks for `GOOGLE_APPLICATION_CREDENTIALS` and the local gcloud ADC file.
   It then tries the Google metadata server.

The `scope` option controls the scope requested in exchanges that accept one.
It defaults to `https://www.googleapis.com/auth/drive`. For example, use
`https://www.googleapis.com/auth/drive.readonly` for a read-only deployment.
Access tokens and refresh tokens retain their existing grants.

The `opendal` facade's default features enable RSA signing for service-account
keys on native targets. Without the facade defaults, native builds can enable
`opendal/reqsign-default-crypto` (or `opendal-reqsign/default-crypto` for
split-crate builds). You can also install a process-wide Reqsign crypto provider
that supports RSA. WebAssembly builds require such a provider for
service-account key signing.

### Shared drives

- `drive_id`: set the id of a shared drive (formerly Team Drive)

By default, OpenDAL resolves `root` inside the user's My Drive. When `drive_id`
is set, OpenDAL resolves `root` inside that shared drive instead and scopes
every lookup and listing to it. The id appears at the end of the shared drive
URL, for example `https://drive.google.com/drive/folders/<drive_id>`.

The authorized identity must have access to the shared drive. Write and create_dir
require the Contributor role or higher. Delete, rename, and copy onto an
existing path move items or send them to the trash, which requires the Content
manager role or higher.

When `root` names a folder, `delete_with("/").recursive(true)` moves its
children to the trash and preserves the folder. Clearing My Drive or a shared
drive at its top level and non-recursive deletion of `"/"` return
`ErrorKind::Unsupported`.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_gdrive::Gdrive;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builder = Gdrive::default()
        .root("/test")
        .access_token("<token>");

    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```

### Via Builder with a shared drive

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_gdrive::Gdrive;

#[tokio::main]
async fn main() -> Result<()> {
    let mut builder = Gdrive::default()
        .drive_id("<drive_id>")
        .root("/test")
        .access_token("<token>");

    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```
