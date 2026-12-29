# Apache OpenDAL™ Checksum Layer

`ChecksumLayer` requests native checksums on writes and verifies stored
checksums on single-response whole-object reads. Attach the layer with
`Operator::layer(ChecksumLayer::new())` to enable both in best-effort mode.

Enable the `layers-checksum` Cargo feature to import `ChecksumLayer` from
`opendal::layers`. With a direct dependency on `opendal-layer-checksum`, import
it from `opendal_layer_checksum`. For manual registration, call
`register_checksum_layer` from the same module with `OperatorRegistry::get()`.

The default write policy requests a fast native checksum (`WriteChecksum::Fast`).
Use `with_write_fast()`, `with_write_any()`, or `with_write_algo(algo)` to choose
a policy. Use `without_write()` to disable automatic write checksum requests.
An explicit per-write checksum takes precedence. Best-effort writes use the
original options if the service lacks checksum support or rejects the injected
policy before returning a writer. Set `with_require_write(true)` to require
support for the configured policy.

Set `with_require_read(true)` to require a supported checksum on whole-object
reads. `with_verify_read(false)` disables read verification and automatic read
checksum requests independently of the write policy.

Verification requests a checksum on unbounded and nonempty bounded forward
reads starting at offset zero.
This includes prefix reads and the first chunk of a chunked read. The layer
preserves the requested range. A bounded read is verified only when its own
response metadata shows that it covers the whole object.
