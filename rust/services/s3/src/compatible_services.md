## Compatible services

The `provider` option requires Rust 0.61 (upcoming) or a binding built with it.
On earlier versions, set `endpoint` and `region` explicitly. An unrecognized
`provider` option can be ignored, sending requests to AWS instead.

Use the `s3` scheme and the `services-s3` feature. For example,
`s3://bucket/prefix?provider=oss&region=cn-hangzhou` selects the Alibaba Cloud
OSS S3 endpoint. The native `oss` service still uses its own API and credentials.

```rust
use opendal_core::{Operator, Result};
use opendal_service_s3::S3;

fn minio() -> Result<Operator> {
    Operator::new(S3::default().provider("minio").bucket("bucket")
        .endpoint("https://minio.example.com"))
}
```

Omit `provider` for AWS S3. A provider uses direct keys, then environment keys,
then shared profile keys. Set `disable_config_load=true` and supply both keys
to prevent ambient AWS keys from reaching a third-party service. Providers do
not discover AWS endpoints or regions, call metadata services, run credential
processes, or use SSO or web identity. A custom credential provider replaces
this chain. Unknown provider names return `ConfigInvalid`.

### Regional endpoints

Set `region` to select the endpoint and signing region. An explicit HTTP(S)
`endpoint` overrides derivation. Supply the base URL without the bucket.
Set `enable_virtual_host_style` or call [`Self::virtual_host_style`] to override
the default. The server must support the chosen addressing style.

| Provider | Default host | Addressing |
| --- | --- | --- |
| `b2` | `s3.{region}.backblazeb2.com` | Path |
| `cos` | `cos.{region}.myqcloud.com` | Virtual host, bucket includes numeric APPID |
| `exoscale` | `sos-{region}.exo.io` | Path |
| `hetzner` | `{region}.your-objectstorage.com` | Virtual host |
| `ionos` | `s3.{location}.ionoscloud.com` | Path, `de` signs for `eu-central-1` host |
| `obs` | `obs.{region}.myhuaweicloud.com` | Virtual host |
| `oss` | `s3.oss-{region}.aliyuncs.com` | Virtual host |
| `ovhcloud` | `s3.{region}.io.cloud.ovh.net` | Virtual host |
| `qingstor` | `s3.{region}.qsstor.com` | Path |
| `scaleway` | `s3.{region}.scw.cloud` | Path |
| `spaces` | `{region}.digitaloceanspaces.com` | Virtual host, signs in `us-east-1` |
| `wasabi` | `s3.{region}.wasabisys.com` | Path |

For Spaces with an explicit endpoint, set `region` to the signing region.
For unsupported IONOS or Wasabi locations, specify the endpoint explicitly.

### Providers with protocol differences

These providers require an explicit endpoint and default to path addressing.
They support write checksum intents. Check the server version for algorithm
support. MinIO and SeaweedFS do not advertise file and directory coexistence.

| Provider | Signing region | Write verification |
| --- | --- | --- |
| `minio` | `auto` | Older versions can omit the CRC64NVME receipt. |
| `ceph-rgw` | `us-east-1` | Uses CRC32C and rejects CRC64NVME. Append is disabled. |
| `garage` | Required | CRC64NVME multipart verification requires Garage 2.5.0 or later. |
| `rustfs` | `us-east-1` | Any and Fast require a matching part checksum. |
| `seaweedfs` | `us-east-1` | Any and Fast select CRC64NVME. Disable append on the S3 gateway. |
| `swift` | `us-east-1` | Swift s3api accepts Any and Fast. |

Garage can ignore `versionId` and return or delete the current object. With
`provider=garage`, OpenDAL returns [`ErrorKind::Unsupported`](opendal_core::ErrorKind::Unsupported)
when you specify a version for `stat`, `read` or `delete`. Versioned copies,
version and delete marker listings, and restores still surface Garage's errors.

With `provider=ceph-rgw`, `Writer::copy_from` and `Writer::copy_from_options`
stream all source ranges through the client, including unconditional copies.
Ceph RGW 21.2.2 can accept a stale source ETag on `UploadPartCopy` and commit
bytes from a replacement object. A ranged `GetObject` enforces `If-Match`,
so OpenDAL leaves `write_can_copy_from` disabled for this provider.
This does not affect `Operator::copy`.

Ceph RGW 19.2.9, 20.2.6 and 21.2.2 ignore the append offset. An append can
succeed but replace the object, and an append sent in several requests can leave
only the last chunk. With `provider=ceph-rgw`, OpenDAL disables append by default
and returns [`ErrorKind::Unsupported`](opendal_core::ErrorKind::Unsupported). If you
connect to Ceph RGW without this provider, set `write_can_append=false` with
[`CapabilityOverrideLayer`](opendal_core::layers::CapabilityOverrideLayer).

On the same releases, a delete with `if_match` or `if_not_changed` can succeed
when the object does not exist. Do not treat success as proof that this call
deleted the object. If a missing object must cause an error, set
`delete_with_if_match=false` with the same layer. Every delete with `if_match`
or `if_not_changed` then returns `ErrorKind::Unsupported` before sending a
request, even if the object exists.

Ceph RGW 19.2.9 also ignores `if_not_exists` and `if_match` when it completes a
multipart upload, so a multipart write or copy can overwrite an existing object.
RGW 20.2.6 and 21.2.2 enforce both. On 19.2.9, also set
`write_with_if_not_exists=false,write_with_if_match=false`. This also disables
these conditions on single-request writes, where RGW 19.2.9 enforces them.

RustFS and Swift accept only Any and Fast on ordinary signed writes and reject
checksum intents on presigned writes. Both verify CRC32C per part and omit the
full-object checksum on multipart completion. Swift can also omit the checksum
on a single PUT. For MinIO, SeaweedFS and Ceph RGW, a missing or invalid
checksum receipt can cause an error after the server stores the object.

### Other endpoints

Use `provider=custom` with an explicit endpoint and signing region for other
S3 gateways. This keeps the provider credential policy without advertising
write checksum verification. For example, use
`s3://bucket?provider=custom&endpoint=https%3A%2F%2Fstorage.googleapis.com&region=auto`
for the Google Cloud Storage XML API. Cloudflare R2, Oracle Cloud Infrastructure
and Supabase retain their [`crate::R2`], [`crate::Oci`] and [`crate::Supabase`]
builders and `r2`, `oci` and `supabase` schemes for account, namespace and
project settings; all three are enabled automatically with `services-s3`.

### Destination conditions on copy

A single `CopyObject` request can succeed without enforcing the destination
existence or ETag condition on these releases:

- MinIO Community Edition `RELEASE.2024-09-22T00-33-43Z`
- Silo `RELEASE.2026-09-16T00-00-00Z`
- Ceph RGW 19.2.9, 20.2.6 and 21.2.2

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

On these Ceph RGW releases, also set `restore_with_if_not_exists=false`.
Restoring a selected version can use `CopyObject` and replace a live object
despite the condition.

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
