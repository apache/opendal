# Service implementation

Keep service crates orthogonal to layers. Translate operations into backend
requests and map responses to OpenDAL results. Leave retries, backoff, polling
waits, operation timeouts, concurrency limits, shared caches, and operational
logging and metrics to layers.

A protocol can require several requests. Keep upload IDs, page cursors, and
other operation state on the handle that uses them. A reader can refresh an
expired download link once for that handle.

Return the `ErrorKind` that describes the failure. Use `Error::set_temporary()`
only for transient failures when the caller can safely repeat the step.
`RetryLayer` decides when to retry. Never probe after a failed mutation and
resend it based on the result.

Withhold a `Capability` if the protocol cannot meet its contract. For example,
if a missing target rejects an entire delete batch and the backend returns no
per-item outcomes, use single deletes instead of reconstructing the batch.
