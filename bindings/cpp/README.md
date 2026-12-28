# Apache OpenDAL™ C++ Binding

[![status: unreleased](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/docs/bindings/cpp)

A C++ binding for OpenDAL, providing access to S3, GCS, Azure Blob, HDFS, the
local filesystem, and 50+ more services through one API.

> **Note** This binding is experimental. The API may change without notice.

Build the C++ binding from source. In this checkout, the default build
includes the blocking API, `memory`, and `services-s3` (covering S3, Cloudflare
R2, OCI, and Supabase).

## Useful Links

- **User guide**: [opendal.apache.org/docs/bindings/cpp](https://opendal.apache.org/docs/bindings/cpp)
- **Services & configuration**: [opendal.apache.org/services](https://opendal.apache.org/services)
- **Source**: [`bindings/cpp/`](https://github.com/apache/opendal/tree/main/bindings/cpp)
- **Examples**: [`bindings/cpp/examples/`](https://github.com/apache/opendal/tree/main/bindings/cpp/examples)
- **Upgrade guide**: [`upgrade.md`](./upgrade.md)

## Build with CMake

- CMake ≥ 3.22 and a Rust toolchain
- Clang, AppleClang, or MSVC with C++17 support for the sync API
- Clang or AppleClang with C++20 support for the async API

On Windows, compile targets that link `opendal_cpp` with the release DLL runtime
(`/MD`) in every configuration to match the Rust static library. In CMake, set
`CMAKE_MSVC_RUNTIME_LIBRARY` to `MultiThreadedDLL` before creating those targets.
When using a system GoogleTest package, use one built with the same runtime.

Create `bindings/cpp/quickstart/CMakeLists.txt` with the following contents.
This project builds the binding and the example together with S3 enabled.

```cmake
cmake_minimum_required(VERSION 3.22)
project(quickstart LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 17)
add_subdirectory(.. opendal_cpp_build)
add_executable(quickstart main.cpp)
target_link_libraries(quickstart PRIVATE opendal_cpp)
```

## Quickstart with S3

Save the example as `quickstart/main.cpp`. From `bindings/cpp/`, run

```shell
cmake -S quickstart -B build/quickstart -DCMAKE_CXX_COMPILER=clang++
cmake --build build/quickstart
./build/quickstart/quickstart
```

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `{"provider", "minio"}` and
`{"endpoint", "https://minio.example.com"}` to the configuration map. See
[Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

```cpp
#include "opendal.hpp"
#include <iostream>

int main() {
    auto op = opendal::Operator::FromUri("s3://my-bucket", {{"region", "us-east-1"}});

    const char* path = "opendal-quickstart/hello.txt";
    op.Write(path, "Hello, OpenDAL!");
    std::cout << op.Read(path) << "\n";
    std::cout << "size=" << op.Stat(path).ContentLength() << "\n";
}
```

Pass only trusted URIs and configuration. The configuration map overrides
matching query keys, but other query settings still apply. For tests without
credentials, use `auto op = opendal::Operator::FromUri("memory:///");`.
With async support enabled, use `opendal::async::Operator::FromUri` with
the same URI and configuration map.

See the [user guide](https://opendal.apache.org/docs/bindings/cpp) for more
examples including streaming reads, directory listing, real backends, and the
async API.

## Integrate with your project

The following examples pin `v0.60.0`, which requires enabling S3 explicitly.

### FetchContent

```cmake
include(FetchContent)
set(OPENDAL_FEATURES "opendal/services-s3" CACHE STRING "OpenDAL features")

FetchContent_Declare(
  opendal-cpp
  GIT_REPOSITORY https://github.com/apache/opendal.git
  GIT_TAG        v0.60.0
  SOURCE_SUBDIR  bindings/cpp
)
FetchContent_MakeAvailable(opendal-cpp)

target_link_libraries(your_target opendal_cpp)
```

### Vendored source

```shell
mkdir third_party && cd third_party
git clone https://github.com/apache/opendal.git
cd opendal && git checkout v0.60.0
```

```cmake
set(OPENDAL_FEATURES "opendal/services-s3" CACHE STRING "OpenDAL features")
add_subdirectory(third_party/opendal/bindings/cpp)
target_link_libraries(your_target opendal_cpp)
```

### CMake options

These options apply to the current checkout.

`OPENDAL_FEATURES` adds comma-separated [Cargo features](https://github.com/apache/opendal/blob/main/rust/opendal/Cargo.toml),
for example `-DOPENDAL_FEATURES=opendal/services-fs` for the local filesystem.
Use `-DOPENDAL_DEFAULT_FEATURES=OFF` to omit S3 and R2. Built-in `memory` and
any explicitly requested features remain available.

Exposing additional Rust layers requires C++ binding code.

| Option                             | Default | Description                            |
| ---------------------------------- | ------- | -------------------------------------- |
| `OPENDAL_DEV`                      | `OFF`   | Enable all development options at once |
| `OPENDAL_DEFAULT_FEATURES`         | `ON`    | Enable S3 and Cloudflare R2 by default |
| `OPENDAL_FEATURES`                 | `""`    | Additional Cargo features              |
| `OPENDAL_ENABLE_ASYNC`             | `OFF`   | Enable async API (requires C++20)      |
| `OPENDAL_ENABLE_TESTING`           | `OFF`   | Build and enable tests                 |
| `OPENDAL_ENABLE_DOCUMENTATION`     | `OFF`   | Build Doxygen docs                     |
| `OPENDAL_ENABLE_ADDRESS_SANITIZER` | `OFF`   | Enable address sanitizer               |

## Contributing

See [CONTRIBUTING.md](../../CONTRIBUTING.md) at the repository root.

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.
