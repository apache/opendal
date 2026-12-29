# Write resumption

A stack with `write_with_resume_token` can reopen a pending upload in a new
process. A checkpoint identifies the upload session. The service determines
which bytes can be reused when a writer reopens it.

## Saving a checkpoint

A fresh writer starts at position zero. Reading `resume_token` performs no
I/O. It returns no token until the service starts an upload session. Small
writes can complete in one request without producing a checkpoint. Buffering
can delay session creation across several writes. Save the token when it
becomes available, including after a failed write. An adapter that takes
ownership of the writer can prevent the caller from observing that token.

The position counts accepted bytes, including buffered writes and copies.
Append counts only bytes accepted by this handle. The position of a running
writer can exceed the durable prefix.

## Restarting a transfer

1. Stop the original writer. Keep the source unchanged and use one writer at
   a time. Reopen the same service, root and path with the saved token and
   matching options, including metadata, conditions and checksum intent.
   The caller remains responsible for matching options that the service
   cannot verify.
2. Opening the writer queries the service. The new position is the length of
   the contiguous, reusable prefix starting at byte zero. A gap or a short
   final part can require replaying bytes that reached the service.
3. Seek the source to the **new** position and write the remaining bytes.
   Close to commit, or abort to request cleanup. Either success clears the
   checkpoint. Dropping the writer leaves cleanup to the service or caller.

Treat tokens as sensitive opaque strings. The service owns their lifetime.
An expired or missing session returns `NotFound` during open. If the previous
commit outcome was uncertain, check the destination before starting over.
Unsupported stacks return `Unsupported` for checkpoint access or resumption.
Combining append with a token returns `ConfigInvalid`. Presigning a resumed
write returns `Unsupported`.

## S3 multipart boundaries

Set a nonzero chunk size when starting a transfer to reuse multiple parts.
The S3 checkpoint records the effective size after applying service limits.
Omit the chunk size on restart to restore it, or specify the same effective
size. A conflicting size, including an explicit zero for a fixed-size upload,
returns `ConfigInvalid`. S3 reuses consecutive parts starting at part 1 only
while each part has exactly that size. Replay from the first gap or size
mismatch, even if later parts have the expected size.

With no initial chunk size or an explicit zero, write boundaries can vary.
Only part 1 has a known source offset after repeated restarts. S3 reuses it
if it meets the multipart minimum (5 MiB). Otherwise replay from byte zero.
Keep the size omitted or zero on restart. The checkpoint also lets the
caller reopen and abort the upload even when no part can be reused.
