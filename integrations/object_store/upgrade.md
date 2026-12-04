# Unreleased

## Upgrade OpenDAL to v0.60

When upgrading to an `object_store_opendal` release built on OpenDAL 0.60,
update your direct `opendal` dependency to `0.60` so both crates use the same
`Operator` type. The integration continues to implement the `object_store`
0.14 API and requires `object_store` 0.14.2 or later in that series.

## Throttled range reads

When the operator uses `ThrottleLayer`, `OpendalStore::get_ranges` acquires
quota before dispatching each merged range. A merged range larger than
`burst` fails with an `object_store::Error::Generic` wrapping OpenDAL
`RateLimited`. Increase `burst` to fit the largest merged span, including
gaps, or batch ranges so each merged span fits.

For sequential reads, call `ObjectStoreExt::get_range` for each range. That
path acquires quota as it delivers bytes and can stream ranges larger than
`burst`.
See the [core throttle migration](https://github.com/apache/opendal/blob/main/core/core/src/docs/upgrade.md#throttlelayer-read-admission).

## Crypto provider for request signing

`object_store_opendal` now enables `reqsign-rustcrypto` by default. If you
build with `default-features = false` and your service needs cryptography for
signing or credential loading, enable `reqsign-rustcrypto` explicitly or
install a process-wide crypto provider before building the operator. See the
[OpenDAL crypto provider migration](https://github.com/apache/opendal/blob/main/core/core/src/docs/upgrade.md#reqsign-021-and-crypto-providers)
for setup instructions.

# Upgrade to v0.60

## Upgrade OpenDAL to v0.59

`object_store_opendal` 0.60 uses `opendal` 0.59 while continuing to implement the `object_store` 0.14 API. Update both OpenDAL dependencies together when they appear in the same dependency graph:

```diff
-opendal = "0.58"
-object_store_opendal = "0.59"
+opendal = "0.59"
+object_store_opendal = "0.60"
```

# Upgrade to v0.59

## Upgrade `object_store` to v0.14

`object_store_opendal` 0.59 implements the `ObjectStore` trait from `object_store` 0.14. Update direct dependencies together so they use the same trait version:

```diff
-object_store = "0.13"
-object_store_opendal = "0.58"
+object_store = "0.14.1"
+object_store_opendal = "0.59"
```

Projects that require `object_store` 0.13, including projects that use DataFusion 54, should pin `object_store_opendal` to `=0.58.0`.
