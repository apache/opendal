# Apache OpenDAL™ PHP Binding

[![status: unreleased](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/docs/bindings/php)

A PHP extension for OpenDAL: access S3, GCS, Azure Blob, the local filesystem,
and other services through one synchronous API, built on the Rust core.

**Status**: experimental / work in progress. Not published to any package
registry. Expect breaking changes.

## Useful Links

- **User guide**: [opendal.apache.org/docs/bindings/php](https://opendal.apache.org/docs/bindings/php)
- **Services & configuration**: [opendal.apache.org/services](https://opendal.apache.org/services)
- **Source**: [`bindings/php/`](https://github.com/apache/opendal/tree/main/bindings/php)
- **ext-php-rs**: [github.com/davidcole1340/ext-php-rs](https://github.com/davidcole1340/ext-php-rs)

## Requirements

- PHP 8.1+ and Clang with libclang
- On Unix, matching PHP development headers and `php-config` on `PATH`
  (`php-dev` on Debian and Ubuntu)
- On Windows, [PHP for Windows](https://windows.php.net/) and nightly Rust
  as required by [ext-php-rs](https://docs.rs/crate/ext-php-rs/0.16.5)
- Rust and Cargo — [rust-lang.org/tools/install](https://www.rust-lang.org/tools/install)

## Quickstart with S3

[Build and install the extension](#build-and-install-the-extension) first.

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `"provider" => "minio"` and
`"endpoint" => "https://minio.example.com"` to the options array. See
[Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

Save the example as `quickstart.php` and run `php quickstart.php`.

```php
<?php
use OpenDAL\Operator;

$op = Operator::from_uri("s3://my-bucket/opendal-quickstart/", [
    "region" => "us-east-1",
]);

$path = "hello.txt";
$op->write($path, "Hello, OpenDAL!");
echo $op->read($path) . "\n";
echo $op->stat($path)->content_length . " bytes\n";
```

The URI path sets the S3 root. Pass only trusted URIs and configuration to
`Operator::from_uri`. The optional array of string options overrides matching
query keys, even with an empty string. Other query options still apply.
Keys are case-insensitive for ASCII letters. Use only one spelling of each
key in the array because the binding passes it as an unordered map.

For tests without credentials, use `Operator::from_uri("memory:///")` or run
`php examples/getting-started.php` from `bindings/php`.

## Build and install the extension

The extension cannot be installed via `pecl` or Composer. Build from source:

```bash
git clone https://github.com/apache/opendal.git
cd opendal/bindings/php
```

On Linux and macOS, run `cargo build`. On Windows with a release PHP
installation, run `cargo +nightly build --release`.

Copy the library for your platform to PHP's `extension_dir`. Add the matching
line to the configuration file shown by `php --ini`.

| Platform | Library | `php.ini` entry |
| --- | --- | --- |
| Linux | `target/debug/libopendal_php.so` | `extension=libopendal_php.so` |
| macOS | `target/debug/libopendal_php.dylib` | `extension=libopendal_php.dylib` |
| Windows | `target/release/opendal_php.dll` | `extension=opendal_php.dll` |

Or use `cargo-php` to build and install in one step:

```bash
cargo install cargo-php
cargo php install
```

Verify with:

```bash
php --ri opendal-php
```

## Running the tests

```bash
cd opendal/bindings/php
composer install
composer test
```

## Contributing

All contributions go through the main OpenDAL repository at
[github.com/apache/opendal](https://github.com/apache/opendal). Open an issue
or pull request there.

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.
