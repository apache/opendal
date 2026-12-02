# Dependencies

The Go binding calls the OpenDAL C shared library through `purego`. Go builds
work with `CGO_ENABLED=0` and do not require `libffi`. The program still needs
a native library built for its platform and compatible with the Go binding's
C ABI.

A checkout uses a matching C library that you build or install. The first
companion release will supply the prebuilt library through a Go module per
platform, with pinned versions in the Go binding's `go.mod`. Use
`-tags opendal_external_lib` and `OPENDAL_C_LIB_PATH` for a custom build.
See the [source build instructions](CONTRIBUTING.md#run-the-guide).
