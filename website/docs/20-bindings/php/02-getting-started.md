---
title: Getting started
sidebar_label: Getting started
description: Write, read, and inspect an S3 object with the OpenDAL PHP extension.
---

# Getting started

[Build and enable the PHP extension](./01-overview.md#building-and-installing-the-extension)
before running this example.

## Write and read an S3 object

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `"provider" => "minio"` and
`"endpoint" => "https://minio.example.com"` to the options array. See
[Compatible providers](/services/s3/#compatible-providers).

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
You can also pass a scheme and [service options](/services) to the constructor,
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

The trailing slash is required; omitting it produces a `NotADirectory` error.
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
