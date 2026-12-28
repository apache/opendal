---
title: Connecting to your storage
sidebar_label: Connecting to your storage
description: Build an OpenDAL operator for any backend — URIs, typed builders, key-value config, credentials, and feature flags.
---

# Connecting to your storage

The URI scheme selects the storage service. See [Services](/services) for
the configuration keys each service accepts.

## From a URI

```rust
use opendal::Operator;

let op = Operator::from_uri("memory://")?;
```

Use `s3://my-bucket/reports?region=us-west-2` for S3 and `memory://` for tests.
Each call with `memory://` creates a fresh store. Reuse the operator to share
files within a test.

The default `auto-register-services` feature registers enabled services before
`main`. If you disable it, call `opendal::install_default()` before using
`Operator::from_uri`. If you build operators only with typed builders
(`Operator::new`) and want to avoid pulling `OperatorRegistry` into your binary
(for example, on `wasm32`), call `opendal::install_default_runtime()` instead.

Only pass trusted URIs and options. Extra options override matching query keys
but leave other keys active. Keep secrets out of URIs that may appear in logs.

With OpenDAL 0.60 or later, use [capability overrides](../04-specifications/04-operator-configuration.mdx#capability-overrides)
to test how your code handles a missing capability. For example,
`memory:///?layers=capability_override&layer.capability_override.overrides=write_with_if_not_exists=false`
disables conditional writes with `if_not_exists`. Test service-specific behavior
against the actual service.

## Enable the service feature

Enable the features for the services you use beyond memory:

```toml
[dependencies]
opendal = { version = "0.59", features = ["services-s3", "services-gcs"] }
```

The in-memory service is always available; every other service needs its
`services-*` feature. Forgetting the feature is the most common reason a service
"doesn't exist" at compile time.

## Build an operator with a builder or map {#build-an-operator}

### From a typed builder

Each service has a builder with checked, discoverable options:

```rust
use opendal::services;
use opendal::Operator;

let op = Operator::new(
    services::S3::default()
        .bucket("my-bucket")
        .region("us-east-1")
        .endpoint("https://s3.amazonaws.com"),
)?;
```

A local filesystem operator roots every path under one directory:

```rust
let op = Operator::new(services::Fs::default().root("/tmp/opendal"))?;
```

### From a key-value map

When configuration comes from a file or environment, build from key-value pairs
instead of naming each setter. The keys are the same as the builder fields:

```rust
use std::collections::HashMap;
use opendal::services;
use opendal::Operator;

let cfg = HashMap::from([
    ("bucket".to_string(), "my-bucket".to_string()),
    ("region".to_string(), "us-east-1".to_string()),
]);

let op = Operator::from_iter::<services::S3>(cfg)?;
```

Use `Operator::via_iter(scheme, pairs)` for the same runtime-selected
construction with explicit key-value config.

## Credentials

Credentials are just more configuration keys. Set them on the builder (for
example S3's `access_key_id` / `secret_access_key`), or supply them through the
key-value map above. Some services can also load credentials from their
platform's default sources — see each service's page under [Services](/services)
for the exact keys and credential behavior.

Avoid hard-coding secrets in source. Read them from the environment or a secret
manager and pass them in when you build the operator.

## One operator per service and root

An operator maps to one service and one root path. To work with two buckets or
two roots, build two operators — they are cheap, lightweight handles that are
safe to share across threads and tasks.
