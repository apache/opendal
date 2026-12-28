---
title: PHP
sidebar_label: Overview
slug: /bindings/php
description: The OpenDAL PHP binding — experimental extension built from Rust source, how to install it, and where to go next.
---

# Apache OpenDAL™ PHP Binding

A PHP extension for OpenDAL: access S3, GCS, Azure Blob, the local
filesystem, and [other services](/services) through one synchronous API,
with the performance of the Rust core underneath.

New to the model behind the API? Read [Concepts](../../03-concepts.mdx) first —
the shared storage semantics and path and operation concepts every binding
expresses through its own native API.

## Status

**Experimental / work in progress.** The binding is unreleased and has no
published package. It is built from source as a native PHP extension using
[ext-php-rs](https://github.com/davidcole1340/ext-php-rs). The API may change
without notice. It is not ready for production use.

## Capabilities

- **Synchronous API** — all calls block; there is no async variant.
- **Binary-safe writes** — `write` stores PHP strings byte for byte.
- **Metadata** — `stat` returns content length, content type, ETag, MD5, and
  entry mode (file or directory).
- **Directory operations** — `create_dir` creates directories recursively.
- **Services** depend on the features enabled in the extension
  [Cargo.toml](https://github.com/apache/opendal/blob/main/bindings/php/Cargo.toml).

## Building and installing the extension

The extension cannot be installed with `pecl` or through Composer. You must
build it from the repository source.

**Requirements**

- PHP 8.1+ and Clang with libclang
- On Unix, matching PHP development headers and `php-config` on `PATH`
  (`php-dev` on Debian and Ubuntu)
- On Windows, [PHP for Windows](https://windows.php.net/) and nightly Rust
  as required by [ext-php-rs](https://docs.rs/crate/ext-php-rs/0.16.5)
- Rust and Cargo — see [rust-lang.org/tools/install](https://www.rust-lang.org/tools/install)

**Step 1 — Clone the repository**

```bash
git clone https://github.com/apache/opendal.git
```

**Step 2 — Build the extension**

```bash
cd opendal/bindings/php
```

On Linux and macOS, run `cargo build`. On Windows with a release PHP
installation, run `cargo +nightly build --release`.

**Step 3 — Enable the extension**

Copy the library for your platform to PHP's `extension_dir`. Add the matching
line to the configuration file shown by `php --ini`.

| Platform | Library | `php.ini` entry |
| --- | --- | --- |
| Linux | `target/debug/libopendal_php.so` | `extension=libopendal_php.so` |
| macOS | `target/debug/libopendal_php.dylib` | `extension=libopendal_php.dylib` |
| Windows | `target/release/opendal_php.dll` | `extension=opendal_php.dll` |

Alternatively, use `cargo-php` to build and install in one step:

```bash
cargo install cargo-php
cargo php install
```

**Verify the installation**

```bash
php --ri opendal-php
```

## Useful Links

- **Source & examples**: [`bindings/php/`](https://github.com/apache/opendal/tree/main/bindings/php)
- **Services & configuration**: [/services](/services)
- **ext-php-rs**: [github.com/davidcole1340/ext-php-rs](https://github.com/davidcole1340/ext-php-rs)

## Next steps

1. [Getting started](./02-getting-started.md) — construct an operator, then write,
   read, inspect, and delete a file.
