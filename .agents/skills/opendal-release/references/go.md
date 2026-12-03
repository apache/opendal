# Go Release Readiness

## Candidate verification

The release inventory in `dev/src/release/package.rs` determines whether the
candidate publishes Go. The inaugural source archive is
`apache-opendal-bindings-go-0.2.0-src.tar.gz`. It contains the Go source and
companion packager, the C binding and the Rust core. Download the voted archive
and run `scripts/verify.py` from the download directory with Rust and Go 1.26+
installed. It builds the extracted C binding with its lockfile and runs the Go
tests against the resulting shared library.

The Go module tag uses the binding version `bindings/go/v<go_ver>`. The five
companion modules use `v<core_ver>` and the final core GitHub Release stores
their assets. Weekly preparation writes the five pins and the target-specific
imports into the candidate. `Bindings Go CI` uses `opendal_external_lib` with a
locally built C library. `release_go.yml` builds and checks the five companions
on the candidate SHA with no publication credentials. Its consumer jobs use a
local Go file proxy and its bundle stays in Actions artifacts. The Linux jobs
run both the C ABI probe and a bundled Go consumer on glibc 2.28.

To recover a missing RC dispatch on a tag with the new Go inventory:

```sh
gh workflow run release_go.yml --repo apache/opendal --ref "v${release_version}"
```

## Publication and recovery

After ATR publishes the voted revision and the final core GitHub Release exists,
the hourly lifecycle dispatches `release_go_publish.yml` on `v<core_ver>`. The
build jobs check the vote and the candidate SHA and freeze the five companions,
protocol files, cumulative version lists and `identity.json` in one Actions
artifact. The publish job uses the existing source signing identity to sign the
zip files and stages the signatures and SHA-256 files in a second artifact on
the same run. It records the identity on the GitHub Release before uploading
missing assets. For each existing asset it checks SHA-256 before skipping it.
Finish the previous Go family's uploads before freezing a newer cumulative list.

If publication fails after some uploads, select **Re-run failed jobs** on the
original official run. It reuses that run's frozen bytes and signatures. An
asset with a different digest stops publication. Compare it with the frozen
bundle to diagnose the conflict. The serialized publish job checks and removes
empty GitHub `starter` placeholders by asset ID before retrying their upload. If the Actions artifacts expired after a
partial upload, recover the original bytes and signatures before completing
publication. A newly built bundle has to match the identity already published.

The hourly workflow verifies the ASF origin and downloads all five companions
through both direct discovery and the public Go proxy with independent clean
module caches and `sum.golang.org` enabled. It compares both Go checksums with
`identity.json`. It then creates the signed binding tag on the voted commit or
verifies the existing tag and signature. After the public proxy serves the root
module zip, it checks `LICENSE` and `NOTICE` and runs a clean `CGO_ENABLED=0`
memory consumer. The next hourly pass can retry propagation with the same tag.
Same-version RC branches stay discoverable through these checks.

## Inaugural release and legacy repository

Before `bindings/go/v0.2.0`, coordinate these steps with the owner of
[apache/opendal-go-services](https://github.com/apache/opendal-go-services):

1. A maintainer with Actions write permission explicitly disables
   `.github/workflows/build_artifacts.yaml`. Confirm the workflow reports
   `disabled_manually` and that all in-flight runs have finished, including any
   `generate` or `tag` jobs.
2. A maintainer with write permission lands the README migration. Identify
   `bindings/go/v0.2.0` as the migration version and link to
   [the main binding and its upgrade guide](https://github.com/apache/opendal/tree/main/bindings/go).
3. The legacy repository admin archives the repository after the README lands
   and the workflow is drained. Coordinate with Apache Infrastructure if the
   release manager lacks repository admin access. Preserve the existing tags so
   pinned consumers can continue downloading the old services.

The publication workflow can prepare and upload companions while this work is
pending. The lifecycle checks all three conditions before it pushes a new
`bindings/go/v0.2.0` tag. Candidates without a Go archive continue on their
existing release path.
