---
title: Ruby
sidebar_label: Overview
slug: /bindings/ruby
description: The OpenDAL Ruby binding — install it, see what it supports, and where to go next.
---

# Apache OpenDAL™ Ruby Binding

A native Ruby binding for OpenDAL: access S3, GCS, Azure Blob, the local
filesystem, and [other services](/services) through one API, with the
performance of the Rust core underneath.

New to the model behind the API? Read [Concepts](../../03-concepts.mdx) first —
the shared storage semantics and path and operation concepts every binding
expresses through its own native API.

:::note
This binding has its own version number, independent of the Rust core. Check
compatibility against the binding's version, not the core's.
:::

## Status

Released and published to [RubyGems](https://rubygems.org/gems/opendal).

## Capabilities

- **Synchronous** — every operation runs on the calling thread; there is no
  async API.
- **One API for every service** — select a bundled service by its scheme
  when you create an operator.
- **File-like `IO`** — `op.open(path, "r")` returns a familiar
  read/write/seek/`readline` object you can stream through.
- **Middlewares** (OpenDAL layers) let you retry requests, limit resource use,
  verify checksums, route paths, and control listings. See
  [Going to production](./05-production.md#middlewares).
- **Presigned requests** — `presign_read`, `presign_write`, `presign_stat`, and
  `presign_delete` return signed HTTP requests on services that support them.

## Installation

The Ruby binding requires Ruby 3.3 or later.

```shell
gem install opendal
```

Or add it to your `Gemfile`:

```ruby
# Gemfile
gem "opendal"
```

## Useful Links

- **API reference**: [opendal.apache.org/docs/ruby](https://opendal.apache.org/docs/ruby/)
- **Services & configuration**: [/services](/services)
- **Rust core docs**: [docs.rs/opendal](https://docs.rs/opendal/latest/opendal/index.html)
- **Source & examples**: [`bindings/ruby/`](https://github.com/apache/opendal/tree/main/bindings/ruby)

## Next steps

1. [Getting started](./02-getting-started.md) — write and read an object in Amazon S3.
2. [Connecting to your storage](./03-connecting.md) — build an operator for any service.
3. [Common tasks](./04-tasks.md) — read, write, stream, list, copy, rename, and presign.
4. [Going to production](./05-production.md) — middlewares, errors, and capability checks.
