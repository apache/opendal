---
title: Getting started
sidebar_label: Getting started
description: Write and read objects in Amazon S3, Cloudflare R2, or Google Cloud Storage with Ruby.
---

# Getting started

## Amazon S3

Replace `my-bucket` and `us-west-2` with your bucket and its AWS Region.
Use an IAM role on EC2 or set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
in your environment. For temporary credentials, also set `AWS_SESSION_TOKEN`.

The program writes a uniquely named object under `reports/`, reads it back,
prints its size, and deletes it. Grant `s3:PutObject`, `s3:GetObject`, and
`s3:DeleteObject` on that prefix.

Save this program as `hello.rb`.

```ruby
require "opendal"
require "securerandom"

op = OpenDal::Operator.new("s3", {
  "bucket" => "my-bucket",
  "region" => "us-west-2",
  "root" => "/reports/",
})

path = "#{SecureRandom.uuid}.txt"
op.write(path, "Hello, OpenDAL!")
puts op.read(path)
puts "size = #{op.stat(path).content_length} bytes"
op.delete(path)
```

```shell
gem install opendal
ruby hello.rb
```

The Ruby binding runs each operation synchronously. `write` takes a `String`
and `read` returns a `String`.

## Cloudflare R2 and S3-compatible storage

For Cloudflare R2, use the `s3` service with your account's S3 endpoint and
the signing region `auto`. Replace `ACCOUNT_ID` and `my-bucket`, then set
`R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` to your R2 S3 credentials.
Replace the operator definition in `hello.rb`.

```ruby
op = OpenDal::Operator.new("s3", {
  "bucket" => "my-bucket",
  "root" => "/reports/",
  "endpoint" => "https://ACCOUNT_ID.r2.cloudflarestorage.com",
  "region" => "auto",
  "access_key_id" => ENV.fetch("R2_ACCESS_KEY_ID"),
  "secret_access_key" => ENV.fetch("R2_SECRET_ACCESS_KEY"),
})
```

For MinIO, use your server's S3 API endpoint (for example,
`http://127.0.0.1:9000`), signing region, and MinIO credentials.

## Google Cloud Storage

Use Google Application Default Credentials. For example, set
`GOOGLE_APPLICATION_CREDENTIALS` to the path of a credentials JSON file.
Use a bucket where you can create, read, and delete objects.
Replace the operator definition and run `ruby hello.rb` again.

```ruby
op = OpenDal::Operator.new("gcs", {
  "bucket" => "my-bucket",
  "root" => "/reports/",
})
```

See [Connecting to your storage](./03-connecting.md) for more configuration
and credential options.

## Local development and tests

To work on disk, point an `fs` operator at a writable directory.

```ruby
op = OpenDal::Operator.new("fs", {"root" => "/tmp/opendal"})
```

For tests without credentials, use `OpenDal::Operator.new("memory", {})`.
Each operator has its own store. Reuse it for the whole test.

<details>
<summary>Complete in-memory example</summary>

```ruby file=bindings/ruby/examples/getting_started.rb region=quickstart
```

</details>
