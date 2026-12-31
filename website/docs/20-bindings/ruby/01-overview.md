---
sidebar_label: Ruby
slug: /bindings/ruby
description: Write and read objects in Amazon S3, Cloudflare R2, or Google Cloud Storage with Ruby.
---

# Apache OpenDAL™ for Ruby

Use OpenDAL in Ruby to read and write objects synchronously or stream data through file-like objects.

## Installation

With Ruby 3.3 or later, install OpenDAL from [RubyGems](https://rubygems.org/gems/opendal).

```shell
gem install opendal
```

You can also add OpenDAL to your `Gemfile`.

```ruby
# Gemfile
gem "opendal"
```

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
ruby hello.rb
```

The Ruby binding runs each operation synchronously. `write` takes a `String`
and `read` returns a `String`.

## Cloudflare R2 and S3-compatible storage

For Cloudflare R2, use the [`r2`](/services/r2/) scheme with your Cloudflare
account ID. Replace `ACCOUNT_ID` and `my-bucket`, then set `R2_ACCESS_KEY_ID`
and `R2_SECRET_ACCESS_KEY` to your R2 S3 credentials. Replace the operator
definition in `hello.rb`.

```ruby
op = OpenDal::Operator.new("r2", {
  "bucket" => "my-bucket",
  "root" => "/reports/",
  "account_id" => "ACCOUNT_ID",
  "access_key_id" => ENV.fetch("R2_ACCESS_KEY_ID"),
  "secret_access_key" => ENV.fetch("R2_SECRET_ACCESS_KEY"),
})
```

For MinIO, use `s3` with your server's access keys, `endpoint` (for example,
`https://minio.example.com`) and signing `region` (often `us-east-1`). Keep the
bucket name out of the endpoint.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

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

## Next steps

- [Connecting to your storage](./03-connecting.md)
- [Common tasks](./04-tasks.md)
- [Going to production](./05-production.md)

## Reference

- [API reference](https://opendal.apache.org/docs/ruby/)
- [Upgrade guide](https://github.com/apache/opendal/blob/main/bindings/ruby/upgrade.md)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/ruby)
