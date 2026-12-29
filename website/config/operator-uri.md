# Connect storage with an OpenDAL URI

An operator binds a service to a root and a set of runtime options. Build it
once for a trusted location, then pass relative paths to operations. This
keeps the same read, write and list code usable in tests and in deployment.
Choose a service present in the installed build. A binding can ship a subset
of the services supported by the Rust workspace.

## Choose the constructor

These expressions use the source APIs with a trusted string `uri` and, where
shown, extra string options. For an offline test, set `uri` to `memory://`
and omit cloud options. Keep the returned operator alive for the whole test.

| Language | URI alone | With extra options |
| --- | --- | --- |
| Rust | `Operator::from_uri(uri)?` | `Operator::from_uri((uri, [("region", "us-west-2")]))?` |
| Python | `opendal.Operator.from_uri(uri)` | `opendal.Operator.from_uri(uri, region="us-west-2")` |
| Node.js | `Operator.fromUri(uri)` | `Operator.fromUri(uri, { region: "us-west-2" })` |
| Go | `opendal.NewOperatorFromURI(uri, nil)` | `opendal.NewOperatorFromURI(uri, opendal.OperatorOptions{"region": "us-west-2"})` |
| Java | `Operator.fromUri(uri)` | `Operator.fromUri(uri, Collections.singletonMap("region", "us-west-2"))` |

Python's `AsyncOperator.from_uri` and Java's `AsyncOperator.fromUri` also
construct operators synchronously. In Go check the returned error before
scheduling `defer op.Close()`. In Java use try-with-resources and import
`java.util.Collections`. Maven Central 0.51.0 predates the Java URI factories.
Use `Operator.of("memory", Collections.emptyMap())` with that artifact.

## Split location from object path

Suppose an application processes the object `reports/2025/jan.csv` in the
bucket `my-bucket`. Pick a root according to what the application needs to
access. These pairs identify the same S3 object.

| Operator URI | Read path |
| --- | --- |
| `s3://my-bucket/?region=us-west-2` | `reports/2025/jan.csv` |
| `s3://my-bucket/reports?region=us-west-2` | `2025/jan.csv` |
| `s3://my-bucket/reports/2025?region=us-west-2` | `jan.csv` |

With the middle choice, list `2025/` and use the entry paths returned by the
operator. Adding `reports/` again would look under `reports/reports/`. Keep
file paths and directory paths distinct. Use `2025/jan.csv` for a file and
`2025/` for a directory. Treat paths as storage keys and use forward slashes
even on Windows. A root prefix helps organize names. Enforce access limits
separately with storage permissions and application validation.

## Try the data path locally

1. Construct one `memory://` operator. Write the five bytes of `Hello` to
   `hello.txt` and read them back. Check the content and the size from stat.
2. If the application supports ranges, read the first two bytes and check
   for `He`. A range counts bytes, so a slice of UTF-8 can split a character.
3. To exercise streaming, write several chunks, finish the upload, then read
   the object incrementally. Compare the concatenated bytes. Read boundaries
   can differ from write boundaries. Report errors during finalization.
4. Delete the file and check the missing-object result. Verify an unrelated
   path survives cleanup. Use a fresh memory operator for the next test.

Memory isolates the application from external state. It cannot establish
that a remote account has access or that a service supports a particular
condition, multipart limit or signing option. Check the operator's capabilities
and handle service errors at the operation that needs the feature.

## Configure a service

The following templates show locations and **separate string options**.
Replace example names with values from trusted application configuration.
Omit unused options. An empty value can override a working default.

- Local files — `fs:///var/data/reports/`. The empty authority matters. The
  third slash starts an absolute path on the machine running the application.
  `fs://var/data` gives the URI a host and fails for the filesystem service.
- Amazon S3 — `s3://my-bucket/reports?region=us-west-2`. Use the workload's
  configured identity where available. For explicit credentials supply
  `access_key_id` and `secret_access_key` together, plus `session_token`
  for temporary credentials. Match the region to the bucket.
- S3-compatible storage — use the S3 URI with `endpoint` set to an approved
  service URL such as `https://objects.example.org` and the signing region
  expected by the deployment. The authority of the S3 URI is the bucket.
  Keep a custom endpoint separate from it.
- Google Cloud Storage — `gcs://my-bucket/reports`. If using a service
  account file, set `credential_path` to its path in the application
  environment. Mount it only where needed. A path on a developer laptop
  may be absent inside a worker container.
- Azure Blob Storage — `azblob://my-container/reports`. Set `endpoint` to
  `https://myaccount.blob.core.windows.net`. For account key authentication
  set `account_name` to `myaccount` and load `account_key` from the secret
  store. The URI names the container within that account.

## Pass options safely

Give the application control of the URI and extra options. For user-selected
objects, accept a validated relative key under a known operator. An arbitrary
URI can select a different endpoint, local path, layer or credential source.
Overriding a single option leaves other query parameters active. Keep secret
values, signed URLs and complete configuration maps out of logs, traces,
exception messages and test fixtures.

Use the URI query for simple non-secret defaults. For example, these two
configurations select the same region and endpoint.

```text
s3://my-bucket/reports?region=us-west-2&endpoint=https%3A%2F%2Fobjects.example.org

s3://my-bucket/reports
region = us-west-2
endpoint = https://objects.example.org
```

Use a URL encoder for individual query values. Pass literal strings in the
options map. Encoding a map value a second time can turn a URL into an invalid
endpoint. Keep option names consistent and use one spelling per key. If the
query sets `region=us-east-1` and the extra options set `region` to
`us-west-2`, the latter wins. Structural fields such as a bucket in the URI
follow the service's own rules. Avoid supplying the same location twice.

## Diagnose failures in order

- A missing constructor usually means a version or import mismatch. Check
  the installed package, native component and generated types together.
- For `Unsupported` during construction, check the scheme and the registered
  services, context providers and layers. Start with a minimal known URI and
  add non-secret settings one at a time. An unsupported operation on an
  existing operator calls for a capability check.
- For `ConfigInvalid`, inspect required fields, key spelling, duration units,
  query encoding and duplicate layer names. Use sanitized values to reproduce.
- Construction can succeed before any remote request. If the first operation
  fails, distinguish transport errors, authorization failures and missing
  objects. Check the expected bucket, region, root and relative key before
  changing credentials. Handle a failed condition as a conflict with the
  caller's assumptions and re-evaluate the intended update before retrying.
