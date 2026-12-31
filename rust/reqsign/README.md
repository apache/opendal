# Apache OpenDAL™ Reqsign integration

`opendal-reqsign` connects [Reqsign](https://docs.rs/reqsign) credential
providers and request signers to OpenDAL HTTP transports and errors.
Services use `context()` to respect the application's crypto provider.
Use `WeakHttpSendAdapter` for signers stored in an `HttpTransportCache` and
`HttpSendAdapter` when the signer owns its transport.

The `opendal` facade selects RustCrypto by default for signing services that
need it. Applications using the split crates can enable `rustcrypto` on
`opendal-reqsign` or call `opendal_reqsign::reqsign_core::crypto::install_default`
before building operators. An installed provider takes precedence.

## License

Licensed under the Apache License, Version 2.0.
