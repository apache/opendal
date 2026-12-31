---
sidebar_label: PHP
slug: /bindings/php
description: Write, read, and inspect an S3 object with the OpenDAL PHP extension.
---

# Apache OpenDAL™ for PHP

Use the OpenDAL PHP extension to read and write binary data as PHP strings.

## Building and installing the extension

Build the native PHP extension from source.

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

## Write and read an S3 object

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For MinIO, use your server's keys and signing region and add its S3 API
endpoint. For example, add `"endpoint" => "https://minio.example.com"` to the options array.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

Save this as `quickstart.php` and run `php quickstart.php`.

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

To use a local directory, call `Operator::from_uri("fs:///tmp/opendal/")`.
You can also pass a scheme and service options to the constructor,
as in `new Operator("fs", ["root" => "/tmp/opendal"])`.

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```php file=bindings/php/examples/getting-started.php region=quickstart
```

</details>

## Check existence before reading

`is_exist` returns `1` if the path exists and `0` otherwise — both are PHP **int**,
not bool. The same applies to `mode->is_file` and `mode->is_dir`. Using them
in an `if` or ternary works because PHP treats `1` as truthy and `0` as falsy,
but `=== true` will always be `false`. Prefer `=== 1` for strict checks.

```php
if ($op->is_exist($path)) {
    $meta = $op->stat($path);
    echo $meta->content_length . " bytes\n";
    // is_file returns 1 (int) for files, 0 for directories/other
    echo $meta->mode->is_file ? "file\n" : "directory\n";
}

// Strict comparison — use === 1, not === true
if ($op->is_exist($path) === 1) {
    // ...
}
```

## Write binary data

Use `write` for text and binary data. It stores the bytes of the PHP string
as provided.

```php
$binaryContent = "prefix\0\x80\xff suffix";
$op->write("data.bin", $binaryContent);

$content = $op->read("data.bin"); // same bytes as $binaryContent
```

`write_binary` is still available for arrays of byte values.

## Create a directory

The trailing slash is optional.
Creation is always recursive (equivalent to `mkdir -p`).

```php
$op->create_dir("logs/app/");
```

## Error handling

The PHP binding throws `OpenDAL\Exception` when OpenDAL returns an error.
The class extends PHP's built-in `\Exception`. Use `getMessage()` to read the
OpenDAL error kind and details, such as `NotFound` when a path is missing.

```php
use OpenDAL\Operator;

try {
    $op = new Operator("fs", ["root" => "/tmp"]);
    $content = $op->read("no-such-file.txt");
} catch (\OpenDAL\Exception $e) {
    echo "Error: " . $e->getMessage() . "\n";
}
```

An unknown scheme, missing required configuration such as `"root"` for `fs`,
or a missing path can produce an OpenDAL error. PHP argument conversion can
also throw separately.

## Reference

- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/php)
