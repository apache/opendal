# Apache OpenDAL™ Reqsign integration

`opendal-reqsign` connects [Reqsign](https://docs.rs/reqsign) credential
providers and request signers to OpenDAL HTTP transports and errors.
Services use `context()` to respect the application's crypto provider.
Use `WeakHttpSendAdapter` for signers stored in an `HttpTransportCache` and
`HttpSendAdapter` when the signer owns its transport.

The `opendal` facade selects AWS-LC (`reqsign-crypto-aws-lc-rs`) by default on
native targets for signing services that need cryptography, matching `reqwest`'s
default Rustls crypto provider. On `wasm32`, `default-crypto` selects
`reqsign-crypto-rustcrypto` with only the algorithms required by enabled
services. Applications using the split crates can enable `aws-lc` (native) or
`rustcrypto` on `opendal-reqsign`, or call
`opendal_reqsign::reqsign_core::crypto::install_default` before building
operators. An installed provider takes precedence.

## License

Licensed under the Apache License, Version 2.0.
