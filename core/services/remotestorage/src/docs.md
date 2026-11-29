## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [ ] ~~create_dir~~
- [x] stat
- [x] read
- [ ] ~~write~~
- [ ] ~~delete~~
- [x] list
- [ ] ~~copy~~
- [ ] ~~rename~~
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

## Notes

[remoteStorage](https://remotestorage.io) is an open protocol for per-user
storage, specified as the IETF draft
[draft-dejong-remotestorage](https://datatracker.ietf.org/doc/draft-dejong-remotestorage/).
The service reads folder descriptions in the format introduced in draft -02.
It is tested against RSilo (draft -27) and armadietto (draft -22).

- **Scope.** The service supports stat, read and list. It does not write or
  delete documents.
- **Authorization.** The service sends `token` as an OAuth bearer token. It
  does not perform WebFinger discovery or the OAuth flow; obtain the storage
  root URL and a token first, then pass them as `endpoint` and `token`.
- **Origin.** Some servers, such as armadietto, accept a token only from the
  origin of the application it was granted to and answer other requests with
  `PermissionDenied`. Set `origin` to that application's origin, for example
  `https://app.example.com`, to send it as the `Origin` header.
- **Folders.** A folder exists only while it contains at least one document.
  Stat on an empty folder returns `NotFound`, and empty folders are not
  listed. The service cannot create folders.
- **Ranged reads.** Range support is optional in remoteStorage, so ranged
  and suffix reads depend on the server supporting the `Range` header. When a
  server ignores it and returns the whole document, the read fails with
  `Unexpected` instead of downloading the document. RSilo and 5apps support
  ranges; armadietto does not, so read whole documents there.
- **Conditional reads.** Reads support `if_none_match`. The specification
  defines no conditional GET for `If-Match`.
- **Last modified.** Servers on drafts before -11 do not report a
  last-modified time.
- **armadietto classic server.** The legacy monolithic armadietto server
  (draft -10) omits `Content-Length` from HEAD responses, so stat on a
  document fails
  ([armadietto#174](https://github.com/remotestorage/armadietto/issues/174)).
  It also returns percent-encoded folder names in listings
  ([armadietto#173](https://github.com/remotestorage/armadietto/issues/173)).
  The current modular armadietto server is not affected.

## Configuration

Use [`crate::RemoteStorageConfig`] for serializable configuration and this
builder's methods for direct construction. The field and method documentation
defines accepted values, defaults, and environment interaction.

## Example

### Via Builder

```rust,no_run
use opendal_core::Operator;
use opendal_core::Result;
use opendal_service_remotestorage::RemoteStorage;

#[tokio::main]
async fn main() -> Result<()> {
    let builder = RemoteStorage::default()
        .endpoint("https://storage.example.com/alice")
        .token("<bearer token>")
        .origin("https://app.example.com")
        .root("/documents/");

    let op: Operator = Operator::new(builder)?;
    Ok(())
}
```
