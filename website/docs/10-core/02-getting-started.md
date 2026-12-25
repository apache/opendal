---
title: Getting started
sidebar_label: Getting started
description: Run your first OpenDAL program in Rust, then point it at a real storage backend.
---

# Getting started

## Your first program

This program writes a file, reads it back, checks its size, and deletes it.
Each call that opens `memory://` creates a fresh store. Reuse the operator
within a test to exercise your storage code without credentials or mocks.

```toml
# Cargo.toml
[dependencies]
opendal = "0.59"
tokio = { version = "1", features = ["full"] }
```

```rust file=rust/examples/getting-started/src/main.rs region=quickstart
```

## Point it at a real backend

Replace `memory://` with a trusted S3 URI and configure credentials separately.
The path in the URI puts `hello.txt` under `reports/` in the bucket.
Enable the `services-s3` feature first.

```toml
opendal = { version = "0.59", features = ["services-s3"] }
```

```rust
use opendal::Operator;

let op = Operator::from_uri("s3://my-bucket/reports?region=us-west-2")?;

op.write("hello.txt", "Hello from S3!").await?;
```

The next page, [Connecting to your storage](./03-connecting.md), covers
the construction options and credentials in depth; [Services](/services) lists
every backend and its configuration keys.

## Blocking vs async {#blocking-vs-async}

OpenDAL is async-first. [`Operator`] exposes `async` methods and needs an async
runtime (Tokio by default).

For synchronous code, enable the `blocking` feature and use
[`blocking::Operator`]. Build it from an async operator, then call the same verbs
without `.await`:

```toml
opendal = { version = "0.59", features = ["blocking"] }
```

```rust
use opendal::blocking;
use opendal::Operator;

// Enter a Tokio runtime; the blocking operator runs every call on it.
let runtime = tokio::runtime::Runtime::new()?;
let _guard = runtime.enter();

let op = Operator::from_uri("memory://")?;
let bop = blocking::Operator::new(op)?;

bop.write("hello.txt", "Hello, World!")?;
let bytes = bop.read("hello.txt")?;
```

`blocking::Operator::new` captures the Tokio runtime that is current when it is
called and returns an error if there is none. Call the blocking operator from
synchronous code, not from inside an async task.

[`Operator`]: https://docs.rs/opendal/latest/opendal/struct.Operator.html
[`blocking::Operator`]: https://docs.rs/opendal/latest/opendal/blocking/struct.Operator.html
