## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [ ] ~~create_dir~~
- [x] stat
- [x] read
- [x] write
- [x] delete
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
It is tested against RSilo (draft -27) and, for stat, read and list only,
armadietto (draft -22).

- **Scope.** The service supports stat, read, list, write and delete. A write
  uploads the whole document in one PUT. The protocol has no copy, rename or
  append.
- **Streaming writes.** Pass `(reader, start..end)` as
  [`opendal_core::WriteInput`] to `Operator::write` or `Operator::write_with`.
  Reader writes require a native target and an HTTP transport that implements
  `fetch_stream`. Otherwise, the write returns `Unsupported`.
  The service streams that exact range in one PUT regardless of `chunk` or
  `concurrent`. Keep the source stable until the write completes. Retries and
  HTTP 307 or 308 redirects reopen the range. After a cross-origin redirect,
  the service omits both `Authorization` and `Origin` for the rest of the chain.
- **Authorization.** The service sends `token` as an OAuth bearer token. It
  does not perform WebFinger discovery or the OAuth flow; obtain the storage
  root URL and a token first, then pass them as `endpoint` and `token`.
- **Origin.** Some servers, such as armadietto, accept a token only from the
  origin of the application it was granted to and answer other requests with
  `PermissionDenied`. Set `origin` to that application's origin, for example
  `https://app.example.com`, to send it as the `Origin` header.
- **Folders.** A folder exists only while it contains at least one document.
  Writing a document creates its parent folders, and deleting the last
  document removes them. Stat on an empty folder returns `NotFound`, empty
  folders are not listed, and the service cannot create folders. Deleting a
  folder path succeeds without sending a request.
- **Name conflicts.** A document and a folder cannot share a name, so writing
  `a` when `a/` holds documents, or `a/b` when `a` is a document, fails. The
  server answers `409`, which the service reports as `Conflict`.
- **Empty documents.** An empty buffer or reader range writes an empty
  document.
- **Content type.** Writes send `content_type`, or
  `application/octet-stream` when it is unset. remoteStorage apps rely on the
  content type to read documents, so set it explicitly.
- **Ranged reads.** Range support is optional in remoteStorage, so ranged
  and suffix reads depend on the server supporting the `Range` header. When a
  server ignores it and returns the whole document, the read fails with
  `Unexpected` instead of downloading the document. RSilo and 5apps support
  ranges; armadietto does not, so read whole documents there.
- **Conditional requests.** Reads support `if_none_match`; the specification
  defines no conditional GET for `If-Match`. The service does not advertise
  conditional writes or deletes, so `if_match` and `if_not_exists` on a write
  and `if_match` on a delete return `Unsupported`. The specification defines
  `If-Match` and `If-None-Match: *` for them, but common servers check the
  condition before an unconditional write or delete, so a concurrent change
  between the check and the mutation can be overwritten or deleted. 5apps and
  armadietto modular check every condition this way (remotestorage/armadietto#184).
  RSilo enforces write conditions atomically only on local and Cloudflare R2
  storage, and delete conditions only on local storage.
- **Last modified.** Servers on drafts before -11 do not report a
  last-modified time.
- **armadietto classic server.** The legacy monolithic armadietto server
  (draft -10) omits `Content-Length` from HEAD responses, so stat on a
  document fails
  ([armadietto#174](https://github.com/remotestorage/armadietto/issues/174)).
  It also returns percent-encoded folder names in listings
  ([armadietto#173](https://github.com/remotestorage/armadietto/issues/173)).
  The current modular armadietto server is not affected.
- **armadietto modular server.** The `2026-08-29-20-39` release exits when
  a client disconnects while a document is streaming
  ([armadietto#182](https://github.com/remotestorage/armadietto/issues/182)),
  which happens when OpenDAL abandons a response, for example after a ranged
  read that the server answered in full. It also appends `; charset=utf-8` to
  some content types, such as `application/json`.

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
