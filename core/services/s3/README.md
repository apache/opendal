# Apache OpenDAL™ Amazon S3 Service

`opendal-service-s3` provides access to Amazon S3 and S3-compatible object storage for
applications built with Apache OpenDAL™. Provider presets supply documented endpoints,
signing regions, and bucket addressing through the same implementation.

## Use through `opendal`

Applications should enable the service or provider they use through its
matching `opendal` facade feature:

```shell
# Generic S3
cargo add opendal --features services-s3
# Cloudflare R2
cargo add opendal --features services-r2
# MinIO
cargo add opendal --features services-minio
```

Configure the matching builder from `opendal::services` and pass it to
`opendal::Operator::new`. Each provider has its own `services-<scheme>`
feature. See the links below for provider configuration and examples.

## Use with `opendal-core`

For OpenDAL versions using Reqsign 0.21, enable `reqsign-rustcrypto` on
`opendal-core` to sign S3 requests with RustCrypto.

```shell
cargo add opendal-core --features reqsign-rustcrypto
cargo add opendal-service-s3
```

To choose your own crypto provider, omit `reqsign-rustcrypto` and call
`opendal_core::reqsign_core::crypto::install_default(provider)` once before
building operators.

Pass a configured service builder to `Operator::new`:

```rust
use opendal_core::{Operator, OperatorRegistry, Result};
use opendal_service_s3::{register_s3_service, S3};

fn build_operator(builder: S3) -> Result<Operator> {
    Operator::new(builder)
}

fn register_for_uri() {
    register_s3_service(OperatorRegistry::get());
}
```

`register_for_uri` registers only the `s3` scheme. Call the corresponding
`register_<scheme>_service` function to register a provider preset.
Registration is only needed for scheme-driven construction through
`Operator::from_uri` or `Operator::via_iter`.

Services that send HTTP requests also require an HTTP transport in
`OperationContext`. See the
[`opendal-core` composition example](https://crates.io/crates/opendal-core).

## Documentation

- [Service configuration and examples](https://opendal.apache.org/services/s3)
- [Cloudflare R2 preset](https://opendal.apache.org/services/r2)
- [MinIO preset](https://opendal.apache.org/services/minio)
- [Akamai Cloud Object Storage preset](https://opendal.apache.org/services/akamai)
- [Ceph RADOS Gateway preset](https://opendal.apache.org/services/ceph-rgw)
- [DigitalOcean Spaces preset](https://opendal.apache.org/services/spaces)
- [Exoscale Simple Object Storage preset](https://opendal.apache.org/services/exoscale)
- [Garage preset](https://opendal.apache.org/services/garage)
- [Hetzner Object Storage preset](https://opendal.apache.org/services/hetzner)
- [IBM Cloud Object Storage preset](https://opendal.apache.org/services/ibm-cos)
- [IDrive e2 preset](https://opendal.apache.org/services/idrive-e2)
- [IONOS Cloud Object Storage preset](https://opendal.apache.org/services/ionos)
- [Neon Object Storage preset](https://opendal.apache.org/services/neon)
- [OVHcloud Object Storage preset](https://opendal.apache.org/services/ovhcloud)
- [Oracle Cloud Infrastructure Object Storage preset](https://opendal.apache.org/services/oci)
- [QingStor Object Storage preset](https://opendal.apache.org/services/qingstor)
- [RustFS preset](https://opendal.apache.org/services/rustfs)
- [Scaleway Object Storage preset](https://opendal.apache.org/services/scaleway)
- [SeaweedFS preset](https://opendal.apache.org/services/seaweedfs)
- [Storj-hosted S3 Gateway preset](https://opendal.apache.org/services/storj)
- [Supabase Storage preset](https://opendal.apache.org/services/supabase)
- [Tigris preset](https://opendal.apache.org/services/tigris)
- [Wasabi Object Storage preset](https://opendal.apache.org/services/wasabi)
- [Backblaze B2 S3 preset](https://opendal.apache.org/services/b2-s3)
- [Google Cloud Storage S3 preset](https://opendal.apache.org/services/gcs-s3)
- [Alibaba Cloud OSS S3 preset](https://opendal.apache.org/services/oss-s3)
- [Tencent Cloud COS S3 preset](https://opendal.apache.org/services/cos-s3)
- [Volcengine and BytePlus TOS S3 preset](https://opendal.apache.org/services/tos-s3)
- [OpenStack Swift s3api preset](https://opendal.apache.org/services/swift-s3api)
- [lakeFS S3 Gateway preset](https://opendal.apache.org/services/lakefs-s3)
- [Huawei Cloud OBS S3 preset](https://opendal.apache.org/services/obs-s3)
- [Rust API documentation](https://docs.rs/opendal-service-s3)
- [Apache OpenDAL documentation](https://opendal.apache.org/docs/)

## License

Licensed under the Apache License, Version 2.0.
