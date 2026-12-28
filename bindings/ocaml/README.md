# Apache OpenDAL™ OCaml Binding (WIP)

[![status: unreleased](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/docs/bindings/ocaml)

An OCaml binding for [Apache OpenDAL](https://opendal.apache.org/) — access
S3, GCS, Azure Blob, local filesystem, and other services through
one API, backed by the Rust core.

> **Experimental / Work in Progress.** APIs may change without notice. Not
> published to opam. Build from source only.

## Useful Links

- **User guide**: https://opendal.apache.org/docs/bindings/ocaml
- **Services & configuration**: https://opendal.apache.org/services
- **Source**: [`bindings/ocaml/`](https://github.com/apache/opendal/tree/main/bindings/ocaml)

## Requirements

- OCaml >= 4.10 and < 5.0 (OCaml 5 is not yet supported)
- Rust stable toolchain (for the `build.rs` native compilation step)
- dune >= 2.1

## Quickstart with S3

[Build the binding](#build-and-install) first. From `bindings/ocaml/`,
edit [`examples/s3.ml`](examples/s3.ml)
and run `dune exec ./examples/s3.exe` after configuring access.

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `("provider", "minio")` and
`("endpoint", "https://minio.example.com")` to `options`. See
[Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

```ocaml
open Opendal

let or_fail = function Ok value -> value | Error message -> failwith message

let () =
  let options = [ ("region", "us-east-1") ] in
  let op =
    or_fail (Operator.from_uri ~options "s3://my-bucket/opendal-quickstart/")
  in
  let path = "hello.txt" in
  or_fail (Operator.write op path (Bytes.of_string "Hello, OpenDAL!"));
  let content = or_fail (Operator.read op path) in
  content |> Array.to_seq |> Bytes.of_seq |> Bytes.to_string |> print_endline
```

Pass only trusted URIs and options to `Operator.from_uri`. The last value for
each ASCII case-insensitive key in `options` overrides the matching query
value, even when empty. Other query options still apply. For external URLs,
construct a new URI from validated, allowlisted components.

Each fallible call returns `('a, string) result`. Here `or_fail` raises an
exception on error. To use the local filesystem, construct the operator with
`Operator.new_operator "fs" [ ("root", "/tmp/opendal") ]`.
For tests without credentials, use `Operator.new_operator "memory" []`.

See the [user guide](https://opendal.apache.org/docs/bindings/ocaml) for
examples covering streaming reads/writes, directory listing, and capability
checks.

## Build and install

Install opam and create a 4.x switch:

```bash
# Install opam (if needed)
bash -c "sh <(curl -fsSL https://raw.githubusercontent.com/ocaml/opam/master/shell/install.sh)"

# macOS
brew install opam

# Debian/Ubuntu
apt-get install opam

# Arch
pacman -S opam
```

Initialize opam and create a switch:

```bash
opam init --bare -a -y          # use --disable-sandboxing on WSL1
opam switch create opendal-ocaml4.14 ocaml-base-compiler.4.14.0
eval $(opam env)
```

Install optional dev tools (recommended for IDE support):

```bash
opam install -y utop odoc ounit2 ocaml-lsp-server ocamlformat ocamlformat-rpc
```

Build and test:

```bash
cd bindings/ocaml
dune build
dune test
```

## Contributing

Contributions are welcome. Standard OCaml style; format with `ocamlformat`
before submitting. See the repository
[CONTRIBUTING.md](https://github.com/apache/opendal/blob/main/CONTRIBUTING.md)
for the general process.

## License and Trademarks

Licensed under the Apache License, Version 2.0:
http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or
trademarks of the Apache Software Foundation.
