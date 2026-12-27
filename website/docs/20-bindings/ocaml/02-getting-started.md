---
title: Getting started
sidebar_label: Getting started
description: Create an operator, read and write files, and handle errors in the OCaml binding.
---

# Getting started

:::warning Experimental / Work in Progress
This binding is unreleased and experimental. Build from source before following
this guide. See [Overview](./01-overview.md) for the build steps.
:::

## Write and read an S3 object

From `bindings/ocaml/`, create a
`quickstart/` directory and save the example as `quickstart/main.ml`.
Create `quickstart/dune` with `(executable (name main) (libraries opendal))`
and run `dune exec ./quickstart/main.exe`.

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys, region,
and S3 API URL. For example, add
`("endpoint", "https://minio.example.com")` to `config`.

```ocaml
open Opendal

let or_fail = function
  | Ok value -> value
  | Error message -> failwith message

let () =
  let config = [ ("bucket", "my-bucket"); ("region", "us-east-1") ] in
  let op = or_fail (Operator.new_operator "s3" config) in
  let path = "opendal-quickstart/hello.txt" in
  or_fail (Operator.write op path (Bytes.of_string "Hello, OpenDAL!"));
  let content = or_fail (Operator.read op path) in
  content |> Array.to_seq |> Bytes.of_seq |> Bytes.to_string |> print_endline
```

`Operator.read` returns `(char array, string) result`. After checking the
result, convert the array to bytes with `Array.to_seq |> Bytes.of_seq`.

To use a local directory, pass `"fs"` and `[ ("root", "/tmp/opendal") ]`
to `Operator.new_operator`. See [Services](/services) for other schemes and
configuration keys.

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
