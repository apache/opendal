# List resumption

A stack with `list_with_resume_token` can continue a native listing after the
caller closes the handle or restarts the process. Save the opaque string
returned by `resume_token` after processing an entry. A new listing with that
token starts at the next entry. Reading the checkpoint performs no I/O.

## Using a checkpoint

- Before the first read, the handle returns a start token or the supplied token.
  This also applies to an empty listing. Only a read that observes the end of
  the listing makes the checkpoint absent. Reading the last entry alone does
  not establish the end.
- Reuse the same service, root, path and options, including page size, traversal,
  version and deletion settings. Omit `start_after` when resuming, even if the
  original scan used it. OpenDAL does not compare requests across handles.
- Treat the token as sensitive. Do not parse, construct, edit or log it.
  OpenDAL keeps no session registry. The service determines cursor validity
  and expiration. OpenDAL propagates service errors when it uses a cursor.

## Page boundaries and consistency

When a page has a successor and no entries remain buffered, the next request
uses the successor cursor directly. Otherwise, resumption fetches the current
page again and skips the entries already consumed. This includes a final page
with no successor before the caller observes the end. An empty page with a
successor does not end the listing.

A checkpoint provides no snapshot or ordering guarantee. If the caller has
consumed `n` entries in a page, changes earlier in that page can cause replay
to duplicate or omit up to `n` entries. The skip can span pages if a page
shrinks. Applications that need exactly-once processing must account for
changes to the listing and coordinate saved progress with their own side effects.

## Errors

- Combining `start_after` and `resume_token` or supplying a malformed OpenDAL
  checkpoint returns `ConfigInvalid`.
- Unsupported stacks and modes, including simulated glob and recursive
  traversal, reject a supplied token with `Unsupported`. Their handles also
  return `Unsupported` when queried for a checkpoint, even after exhaustion.
- Reading a checkpoint while a read is pending or after a terminal stream
  error returns `Unexpected`. Cancelling a wait can leave a read pending.
