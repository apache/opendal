# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

cmake_minimum_required(VERSION 3.22)

# Forward the Cargo arguments after the script and the -- separator.
math(EXPR last_arg "${CMAKE_ARGC} - 1")
foreach(index RANGE 5 ${last_arg})
    list(APPEND cargo_args "${CMAKE_ARGV${index}}")
endforeach()

# Ask Cargo to resolve its compiler with the same config and working directory
# as the binding build. Replacing only the compiler keeps both Cargo wrappers.
cmake_path(GET RUST_LINK_RESPONSE PARENT_PATH build_dir)
set(probe_dir "${build_dir}/cargo-link-probe")
file(MAKE_DIRECTORY "${probe_dir}")
file(CONFIGURE OUTPUT "${probe_dir}/Cargo.toml" CONTENT [=[
[package]
name = "opendal-cpp-link-probe"
version = "0.0.0"
edition = "2024"
publish = false

[lib]
path = "lib.rs"

[workspace]
]=])
file(CONFIGURE OUTPUT "${probe_dir}/lib.rs" CONTENT "")
file(CONFIGURE OUTPUT "${probe_dir}/build.rs" CONTENT [=[
fn main() {
    let rustc = std::env::var("RUSTC").expect("Cargo did not provide RUSTC");
    println!("cargo::rerun-if-changed=compiler-probe");
    println!("cargo::rustc-env=OPENDAL_CPP_RUSTC={rustc}");
}
]=])
file(TOUCH "${probe_dir}/compiler-probe")
execute_process(
    COMMAND cargo check --manifest-path "${probe_dir}/Cargo.toml" --target host-tuple
            --quiet --color=never --message-format=json-render-diagnostics
    OUTPUT_VARIABLE probe_output
    COMMAND_ERROR_IS_FATAL ANY
)
string(REGEX MATCH "[^\r\n]*\"reason\":\"build-script-executed\"[^\r\n]*" probe_result "${probe_output}")
if(NOT probe_result)
    message(FATAL_ERROR "Cargo did not report the configured Rust compiler")
endif()
string(JSON rustc GET "${probe_result}" env 0 1)
string(SHA256 compiler_id "${rustc}")

# The cfg distinguishes this final compilation from one without the compiler
# shim. Cargo replays its diagnostics when it reuses the same artifact.
execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env "RUSTC=${CMAKE_CURRENT_LIST_DIR}/cargo-link/rustc"
            "OPENDAL_CPP_RUSTC=${rustc}" cargo rustc --lib ${cargo_args}
            --color=never --message-format=json-render-diagnostics
            -- "--cfg=opendal_cpp_cmake_link=\"${compiler_id}\"" --print=native-static-libs
    OUTPUT_QUIET
    ERROR_VARIABLE diagnostics
    RESULT_VARIABLE status
)
set(search_result "(^|\n)opendal-cpp-link-search:([^\r\n]*)")
string(REGEX REPLACE "${search_result}" "\\1" display "${diagnostics}")
message("${display}")
if(NOT status STREQUAL "0")
    message(FATAL_ERROR "Cargo failed to build the OpenDAL C++ static library (${status})")
endif()
if(NOT diagnostics MATCHES "${search_result}")
    message(FATAL_ERROR "Cargo did not report native search paths for opendal-cpp")
endif()
set(search_paths "${CMAKE_MATCH_2}")
if(NOT diagnostics MATCHES "(^|\n)note: native-static-libs: ([^\r\n]+)")
    message(FATAL_ERROR "Cargo did not report native-static-libs for opendal-cpp")
endif()
set(native_libraries "${CMAKE_MATCH_2}")
# Clang can expand the response in the driver. A library as the first token
# keeps -Xlinker from pulling the first -L out of the ordered search paths.
file(CONFIGURE OUTPUT "${RUST_LINK_RESPONSE}" CONTENT "@native_libraries@\n@search_paths@\n" @ONLY)
