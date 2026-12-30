---
sidebar_label: OCaml
slug: /bindings/ocaml
description: Create an operator, read and write files, and handle errors in the OCaml binding.
---

# Apache OpenDAL™ for OCaml

Use a blocking OCaml API that returns a `result` for each fallible storage operation.

## Building from source

Install Rust and use OCaml 4.10 or later in the 4.x series. Build from source with dune.

```bash
# 1. Install opam (if not already installed)
bash -c "sh <(curl -fsSL https://raw.githubusercontent.com/ocaml/opam/master/shell/install.sh)"

# 2. Create a 4.x switch (OCaml 5 is not supported)
opam switch create opendal-ocaml4.14 ocaml-base-compiler.4.14.0
eval $(opam env)

# 3. Install development tools (optional but recommended)
opam install -y utop odoc ounit2 ocaml-lsp-server ocamlformat ocamlformat-rpc

# 4. Build
cd bindings/ocaml
dune build

# 5. Run tests
dune test
```

## Write and read an S3 object

From `bindings/ocaml/`, edit [`examples/s3.ml`](https://github.com/apache/opendal/blob/main/bindings/ocaml/examples/s3.ml)
and run `dune exec ./examples/s3.exe` after configuring access.

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For MinIO, use your server's keys and signing region and add its S3 API
endpoint. For example, add `("endpoint", "https://minio.example.com")` to `options`.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

```ocaml file=bindings/ocaml/examples/s3.ml region=quickstart
```

Pass only trusted URIs and options to `Operator.from_uri`. The last value for
each ASCII case-insensitive key in `options` overrides the matching query
value, even when empty. Other query options still apply. For external URLs,
construct a new URI from validated, allowlisted components.

`Operator.read` returns `(char array, string) result`. After checking the
result, convert the array to bytes with `Array.to_seq |> Bytes.of_seq`.

To use a local directory, pass `"fs"` and `[ ("root", "/tmp/opendal") ]`
to `Operator.new_operator`.

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```ocaml file=bindings/ocaml/examples/getting_started.ml region=quickstart
```

</details>

## Error handling

Every fallible function returns `('a, string) result`. The idiomatic pattern is
`match`:

```ocaml
match Operator.read op "maybe-missing.txt" with
| Ok content ->
    (* use content *)
    let text = content |> Array.to_seq |> Bytes.of_seq |> Bytes.to_string in
    print_endline text
| Error msg ->
    (* msg is a string description of the error *)
    Printf.eprintf "Error: %s\n" msg
```

You can also use `Result.get_ok` to raise an exception on error (useful in
tests and scripts):

```ocaml
let content = Operator.read op "file.txt" |> Result.get_ok in
```

## Streaming reads and writes

For large files, avoid loading everything into memory:

```ocaml
(* Streaming read — read 1 KiB starting at byte offset 0 *)
match Operator.reader op "big.bin" with
| Error err -> Printf.eprintf "Reader failed: %s\n" err
| Ok r ->
    let buf = Bytes.create 1024 in
    (match Operator.Reader.pread r buf 0L with
    | Ok n -> Printf.printf "Read %d bytes\n" n
    | Error err -> Printf.eprintf "pread failed: %s\n" err)
```

```ocaml
(* Streaming write — write in chunks, then close to commit *)
match Operator.writer op "big.bin" with
| Error err -> Printf.eprintf "Writer failed: %s\n" err
| Ok w ->
    ignore (Operator.Writer.write w (Bytes.of_string "first chunk\n"));
    ignore (Operator.Writer.write w (Bytes.of_string "second chunk\n"));
    (match Operator.Writer.close w with
    | Ok _meta -> print_endline "Upload complete"
    | Error err -> Printf.eprintf "Close failed: %s\n" err)
```

`Writer.close` must be called to commit the upload; it returns metadata for the
written object.

## Listing a directory

`list` loads all entries into an array; `lister` streams them one at a time:

```ocaml
(* Batch listing *)
match Operator.list op "data/" with
| Error err -> Printf.eprintf "List failed: %s\n" err
| Ok entries ->
    Array.iter
      (fun entry -> Printf.printf "%s\n" (Operator.Entry.name entry))
      entries
```

```ocaml
(* Streaming listing — memory-efficient for large directories *)
match Operator.lister op "data/" with
| Error err -> Printf.eprintf "Lister failed: %s\n" err
| Ok lst ->
    let rec loop () =
      match Operator.Lister.next lst with
      | Ok (Some entry) ->
          Printf.printf "%s\n" (Operator.Entry.name entry);
          loop ()
      | Ok None -> ()   (* end of listing *)
      | Error err -> Printf.eprintf "Next failed: %s\n" err
    in
    loop ()
```

## Checking capabilities

Not every service supports every operation. Query capabilities before calling
optional operations like `copy` or `rename`:

```ocaml
let info = Operator.info op in
let cap  = Operator.OperatorInfo.capability info in
if Operator.Capability.copy cap then
  ignore (Operator.copy op "source.txt" "backup.txt")
else
  print_endline "copy not supported by this backend"
```

## Reference

- [Operator interface](https://github.com/apache/opendal/blob/main/bindings/ocaml/lib/operator.mli)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/ocaml)
