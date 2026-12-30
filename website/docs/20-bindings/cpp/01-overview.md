---
sidebar_label: C++
slug: /bindings/cpp
description: Build the OpenDAL C++ binding with S3 support and read and write an object.
---

# Apache OpenDAL™ for C++

Use `opendal::Operator` to access object storage and local files from C++.

## Build the library {#build-the-binding}

Install CMake 3.22 or later, Rust, and Clang with C++17 support. In this
checkout, the default build includes `memory` and `services-s3` (covering S3,
Cloudflare R2, OCI, and Supabase).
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

`OPENDAL_FEATURES` adds comma-separated [Cargo features](https://github.com/apache/opendal/blob/main/rust/opendal/Cargo.toml),
for example `-DOPENDAL_FEATURES=opendal/services-fs` for the local filesystem.
Use `-DOPENDAL_DEFAULT_FEATURES=OFF` to omit S3 (including R2, OCI, and
Supabase). Built-in `memory` and any explicitly requested features remain
available.

## Write and read an S3 object {#point-it-at-a-real-backend}

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For MinIO, use your server's keys and signing region and add its S3 API
endpoint. For example, add `{"endpoint", "https://minio.example.com"}` to the configuration map.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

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
matching query keys, but other query settings still apply.

Save the example as `quickstart/main.cpp`. From `bindings/cpp/`, run

```shell
cmake -S quickstart -B build/quickstart -DCMAKE_CXX_COMPILER=clang++
cmake --build build/quickstart
./build/quickstart/quickstart
```

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```cpp file=bindings/cpp/examples/getting_started.cpp region=quickstart
```

</details>

## Other build options

To run the bundled in-memory example with MSVC, install Ninja and run these commands
from the repository root in an x64 Visual Studio Developer Command Prompt.

```bat
cmake -S bindings/cpp/examples -B build/cpp -G Ninja -DCMAKE_CXX_COMPILER=cl
cmake --build build/cpp
build\cpp\getting-started.exe
```

To enable tests and documentation, add `-DOPENDAL_DEV=ON` to the CMake
configuration command. Exposing additional Rust layers requires C++ binding code.

## Integration via CMake

The following examples pin `v0.60.0`, which requires enabling S3 explicitly.

### FetchContent (recommended)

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

### Prerequisites

- CMake ≥ 3.22
- Clang, AppleClang, or MSVC with C++17 support for the sync API
- Clang or AppleClang with C++20 support for the async API

## Streaming reads

For large objects, use `GetReader` to avoid an unnecessary copy into a
`std::string`. `ReaderStream` wraps the reader as a standard `std::istream`:

```cpp
#include "opendal.hpp"
#include <iostream>
#include <string>

int main() {
    opendal::Operator op("memory");
    op.Write("data.bin", "some large content");

    // Read in chunks via Reader.
    {
        auto reader = op.GetReader("data.bin");
        char buf[64];
        std::streamsize n = reader.Read(buf, sizeof(buf));
        std::cout.write(buf, n);
        std::cout << "\n";
    }

    // Or wrap as a standard istream.
    {
        opendal::ReaderStream stream(op.GetReader("data.bin"));
        std::string token;
        stream >> token;  // reads first whitespace-delimited token
        std::cout << token << "\n";
    }
}
```

## Listing a directory

`Operator::List` returns all entries at once. `GetLister` gives a lazy
iterator you can loop over:

```cpp
#include "opendal.hpp"
#include <iostream>

int main() {
    opendal::Operator op("memory");
    op.Write("dir/a.txt", "a");
    op.Write("dir/b.txt", "b");

    // Eager list — returns std::vector<opendal::Entry>.
    auto entries = op.List("dir/");
    for (const auto& entry : entries) {
        std::cout << entry.path << "\n";
    }

    // Lazy lister — useful for large directories.
    auto lister = op.GetLister("dir/");
    for (const auto& entry : lister) {
        std::cout << entry.path << "\n";
    }
}
```

## Async API

The async API is a separate opt-in header that requires C++20 and Clang/AppleClang.
Enable it from `bindings/cpp/build` when configuring CMake:

```shell
cmake -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ \
      -DOPENDAL_ENABLE_ASYNC=ON ..
```

Then use `opendal::async::Operator` from `opendal_async.hpp`. Operations return
Rust futures which you `.await` or block on via your async runtime:

```cpp
#include "opendal_async.hpp"
#include <cstdint>
#include <string_view>
#include <vector>

int main() {
    opendal::async::Operator op("memory");

    // Write requires a std::span<uint8_t> as the second argument.
    std::string_view content = "Hello, OpenDAL!";
    std::vector<uint8_t> buf(content.begin(), content.end());
    auto write_fut = op.Write("hello.txt", std::span<uint8_t>(buf));
    // ... await write_fut ...

    auto read_fut = op.Read("hello.txt");
    // ... await read_fut ...
}
```

See
[`bindings/cpp/include/opendal_async.hpp`](https://github.com/apache/opendal/blob/main/bindings/cpp/include/opendal_async.hpp)
for the current method signatures.

## Reference

- [Common tasks](./04-tasks.md)
- [Examples](https://github.com/apache/opendal/tree/main/bindings/cpp/examples)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/cpp)
