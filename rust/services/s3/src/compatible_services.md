## Compatible Services

OpenDAL provides provider presets for services with a maintained, narrow
configuration contract:

- Use [`crate::R2`] or the `r2` scheme for Cloudflare R2.
- Use [`crate::Minio`] or the `minio` scheme for MinIO deployments.
- Use [`crate::Akamai`] or the `akamai` scheme for Akamai Cloud Object Storage.
- Use [`crate::CephRgw`] or the `ceph-rgw` scheme for Ceph RADOS Gateway.
- Use [`crate::Exoscale`] or the `exoscale` scheme for Exoscale Simple Object Storage.
- Use [`crate::Garage`] or the `garage` scheme for Garage deployments.
- Use [`crate::Hetzner`] or the `hetzner` scheme for Hetzner Object Storage.
- Use [`crate::IbmCos`] or the `ibm-cos` scheme for IBM Cloud Object Storage.
- Use [`crate::IdriveE2`] or the `idrive-e2` scheme for IDrive e2.
- Use [`crate::Ionos`] or the `ionos` scheme for IONOS Cloud Object Storage.
- Use [`crate::Neon`] or the `neon` scheme for Neon Object Storage.
- Use [`crate::Oci`] or the `oci` scheme for Oracle Cloud Infrastructure Object Storage.
- Use [`crate::Ovhcloud`] or the `ovhcloud` scheme for OVHcloud Object Storage.
- Use [`crate::Qingstor`] or the `qingstor` scheme for QingStor Object Storage.
- Use [`crate::Rustfs`] or the `rustfs` scheme for RustFS deployments.
- Use [`crate::Scaleway`] or the `scaleway` scheme for Scaleway Object Storage.
- Use [`crate::Seaweedfs`] or the `seaweedfs` scheme for SeaweedFS S3 gateways.
- Use [`crate::Spaces`] or the `spaces` scheme for DigitalOcean Spaces.
- Use [`crate::Storj`] or the `storj` scheme for the Storj-hosted S3 Gateway.
- Use [`crate::Supabase`] or the `supabase` scheme for Supabase Storage.
- Use [`crate::Tigris`] or the `tigris` scheme for Tigris.
- Use [`crate::Wasabi`] or the `wasabi` scheme for Wasabi Object Storage.

The presets own provider defaults and validation. Their capabilities describe the
shared S3 implementation. Check the provider guides for endpoint-specific limits.
Presets built on the shared credential chain accept a provider's key pair
explicitly or load it from the standard AWS environment variables or shared
credentials file. Explicit credentials take precedence.
If a preset points to a third-party endpoint and your process also holds AWS
credentials, set `disable_config_load = true` to use only explicitly configured keys.
Use the generic [`crate::S3`] builder for AWS S3, for compatible services without
a built-in preset, or when an application requires S3 options outside a preset's
contract.

### AWS S3

[AWS S3](https://aws.amazon.com/s3/) is the default implementations of s3 services. Only `bucket` is required.

```rust,ignore
builder.bucket("<bucket_name>");
```

### Native services and S3 presets

The facade registers the native services under their existing schemes. The
S3 presets use separate schemes and their own Cargo features. Enable the
corresponding preset feature to select an S3 API explicitly.

- Use [`crate::B2S3`] or the `b2-s3` scheme for Backblaze B2.
- Use [`crate::CosS3`] or the `cos-s3` scheme for Tencent Cloud COS.
- Use [`crate::GcsS3`] or the `gcs-s3` scheme for Google Cloud Storage.
- Use [`crate::LakefsS3`] or the `lakefs-s3` scheme for the lakeFS S3 Gateway.
- Use [`crate::ObsS3`] or the `obs-s3` scheme for Huawei Cloud OBS in the China public cloud.
- Use [`crate::OssS3`] or the `oss-s3` scheme for Alibaba Cloud OSS.
- Use [`crate::SwiftS3api`] or the `swift-s3api` scheme for OpenStack Swift s3api.
- Use [`crate::TosS3`] or the `tos-s3` scheme for Volcengine and BytePlus TOS.

Applications can override a scheme in the process-wide operator registry.
For example, enable `services-gcs-s3` in the facade and register `GcsS3`
for `gcs` after initializing the default registry.

```rust,ignore
use opendal::{Operator, OperatorRegistry, services::GcsS3};

opendal::init_default_registry();
OperatorRegistry::get().register::<GcsS3>("gcs");
let op = Operator::from_uri("gcs://example-bucket/prefix")?;
```

After an override, URIs use the selected preset's fields and URI syntax.
In particular, the Swift and lakeFS presets use the URI authority for the
bucket and take the gateway URL in the `endpoint` option. The native Swift
and lakeFS schemes use the authority for the endpoint.

### Destination conditions on copy

A single `CopyObject` request can succeed without enforcing the destination
existence or ETag condition on these releases:

- MinIO Community Edition `RELEASE.2024-09-22T00-33-43Z`
- Silo `RELEASE.2026-09-16T00-00-00Z`

For an operator connected to one of these releases, disable both destination
copy capabilities. With this override, `copy_with` and `copier_with` return
[`ErrorKind::Unsupported`](opendal_core::ErrorKind::Unsupported) before sending
a request when `if_not_exists` is enabled or `if_match` is set.

```rust
# fn disable_destination_copy_conditions(op: opendal_core::Operator) -> opendal_core::Result<opendal_core::Operator> {
use opendal_core::layers::CapabilityOverrideLayer;

let op = op.layer(CapabilityOverrideLayer::from_overrides(
    "copy_with_if_not_exists=false,copy_with_if_match=false",
)?);
# Ok(op)
# }
```

### Replacing metadata on copy

The S3 service advertises `copy_with_replace_metadata` and
`copy_with_user_metadata` for every endpoint. With `replace_metadata`
enabled, single-request copy sends `x-amz-metadata-directive: REPLACE` and
multipart copy sets the destination metadata on `CreateMultipartUpload`.
Omit the metadata options to reset the copied metadata to service defaults.
Content-Type, Content-Language, Content-Disposition, Content-Encoding,
and Cache-Control are best effort. Stat the destination to verify their stored
values. For both copy paths, OpenDAL omits Content-Encoding on S3 Express
directory buckets unless the value is `aws-chunked`.

Ordinary `CopyObject` uses S3's default metadata directive. Ordinary multipart
copy creates a new upload with the service defaults.

The supplied-metadata paths have been exercised on AWS S3, Garage v2.1.0,
SeaweedFS 4.52, Silo, and MinIO. If an endpoint ignores or rejects the directive,
disable these capabilities on that operator:

```rust,ignore
let op = Operator::new(builder)?.layer(CapabilityOverrideLayer::new(|cap| {
    cap.with_copy_with_replace_metadata(false)
        .with_copy_with_user_metadata(false)
}));
```
