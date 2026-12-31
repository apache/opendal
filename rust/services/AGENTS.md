# Service implementation

Keep service crates orthogonal to layers. Translate operations into backend
requests and map responses to OpenDAL results. Leave backoff, polling waits,
shared caches, operational logging, and metrics to layers.

A driver may synchronize access to a native resource. For example, an SFTP
connection pool can cap concurrent SSH handshakes to respect OpenSSH's
`MaxStartups`. Layers still own operation-level concurrency limits, timeouts,
and retry policy.

A protocol can require several requests. Keep upload IDs, page cursors, and
other operation state on the handle that uses them. A reader can refresh an
expired download link once for that handle.

Return the `ErrorKind` that describes the failure. Use `Error::set_temporary()`
only for transient failures when the caller can safely repeat the step.
`RetryLayer` decides when to retry. Never probe after a failed mutation and
resend it based on the result.

Withhold a `Capability` if the protocol cannot meet its contract natively. For
example, if a missing target rejects an entire delete batch and the backend
returns no per-item outcomes, use single deletes instead of reconstructing the
batch. Do not manufacture missing capabilities such as `copy`, `rename`, or
`if_not_exists` on database or key-value backends using manual SQL transactions,
isolation-level overrides, `FOR UPDATE` locking, post-failure existence probes,
driver cancellation workarounds, or reading full values into memory to delete
and re-insert them under another key.
