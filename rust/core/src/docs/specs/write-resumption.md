# Write resumption

A stack with `write_with_resume_token` can reopen an interrupted upload in
another process. A `WriteResumeToken` is an opaque serializable checkpoint.
`token.offset()` is the exact length of the contiguous prefix the writer has
confirmed, starting at byte zero.

## Saving a checkpoint

Reading a checkpoint performs no I/O. A fresh writer returns no token until
it has enough state to reopen the upload. A session can have a checkpoint
at offset zero. Small writes may finish in a single request without ever
producing a checkpoint.

Save updated tokens as writes progress. A successful write can leave bytes
buffered or in flight. Parts that finish out of order do not advance the
offset across a gap. A failed write or close may still leave a usable
checkpoint. Save it before dropping the writer or handing it to an adapter
that takes ownership.

Serialize and store the checkpoint privately with the source and destination
identity using any `serde` format. Tokens can contain sensitive upload
identifiers and grow with the number of parts. Do not construct or inspect
the serialized fields directly, and use only checkpoints from a trusted
source.

## Restarting a transfer

1. Stop the previous writer. Keep the source unchanged and use one writer
   at a time. Deserialize the saved checkpoint and reopen the same service,
   root and path with matching metadata, conditions and checksum intent.
2. Opening validates the checkpoint locally. It never lists remote parts or
   discovers bytes beyond the saved prefix. Replay the source starting at
   `token.offset()`, even if later writes had succeeded. Chunk size and
   concurrency can change within service limits.
3. Close to commit the complete object, or abort to request cleanup.
   Successful close or abort clears the writer's checkpoint. Discard saved
   copies. Dropping a writer leaves cleanup to the service or caller.

A checkpoint does not guarantee that the upload still exists. An expired
or already committed upload can fail during subsequent I/O. If the outcome
of an earlier commit is uncertain, verify the destination before retrying.

## Errors

- An invalid or incompatible checkpoint returns `ConfigInvalid`. OpenDAL does
  not compare destination or options across handles; the caller is responsible
  for matching the service, root, path and options.
- Combining append and a checkpoint returns `ConfigInvalid`.
- Unsupported stacks return `Unsupported` for checkpoint access or resumption.
  One-shot writes and presigned writes reject checkpoints with `Unsupported`.
