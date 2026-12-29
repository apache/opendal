# Apache OpenDAL™ Ruby Binding

[![Gem Version](https://img.shields.io/gem/v/opendal)](https://rubygems.org/gems/opendal)
[![Gem Downloads (for latest version)](https://img.shields.io/gem/dtv/opendal)](https://rubygems.org/gems/opendal)

OpenDAL's Ruby [gem](https://rubygems.org/gems/opendal): access S3, GCS, Azure Blob, the local filesystem, and other services through one API.

![OpenDAL Architecture](https://opendal.apache.org/img/architectural.png)

We release the OpenDAL Ruby binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the Ruby binding version instead of the `opendal` crate
version.

## Useful Links

- [User guide](https://opendal.apache.org/docs/bindings/ruby)
- [Services & configuration](https://opendal.apache.org/services)
- [API reference](https://opendal.apache.org/docs/ruby/)
- [Upgrade guide](./upgrade.md)
- [Rust core documentation](https://docs.rs/opendal/latest/opendal/index.html)

## Installation

The Ruby binding requires Ruby 3.3 or later. Precompiled gems support Ruby
3.3, 3.4, 4.0, and 4.1. The source gem builds the native extension during
installation and requires Rust 1.95 or later.

```shell
gem install opendal
```

Or add it to your `Gemfile`:

```ruby
# Gemfile
gem "opendal"
```

## Quickstart

Replace `my-bucket` and `us-west-2` with your Amazon S3 bucket and its Region.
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

### Cloudflare R2 and S3-compatible storage

For Cloudflare R2, use the `r2` scheme with your Cloudflare account ID. Replace
`ACCOUNT_ID` and `my-bucket`, then set `R2_ACCESS_KEY_ID` and
`R2_SECRET_ACCESS_KEY` to your R2 S3 credentials. Replace the operator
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
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

For offline tests, use `OpenDal::Operator.new("memory", {})` and reuse the
operator within a test.

See the [user guide](https://opendal.apache.org/docs/bindings/ruby) for connecting to storage, common tasks, middlewares, and error handling.

## Contributing

Development setup and contribution instructions live in [CONTRIBUTING.md](CONTRIBUTING.md).

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.
