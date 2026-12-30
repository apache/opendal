# Apache OpenDAL™ Reqsign integration

`opendal-reqsign` connects [Reqsign](https://docs.rs/reqsign) credential
providers and request signers to OpenDAL HTTP transports and errors.
Services use `context()` to respect the application's crypto provider.
Use `WeakHttpSendAdapter` for signers stored in an `HttpTransportCache` and
`HttpSendAdapter` when the signer owns its transport.

The `opendal` facade enables `default-crypto` by default for signing services,
selecting AWS-LC (`reqsign-crypto-aws-lc-rs`) on native targets (matching
`reqwest`'s default Rustls crypto provider) and `reqsign-crypto-rustcrypto` on
`wasm32`. Applications using the split crates can enable `default-crypto` on
`opendal-reqsign`, or choose any custom `CryptoProvider` by calling
`opendal_reqsign::reqsign_core::crypto::install_default` before building
operators. An installed provider takes precedence.

## License

Licensed under the Apache License, Version 2.0.
