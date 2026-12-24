// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#![warn(missing_docs)]
// This crate is the C binding for the OpenDAL project.
// So it's type node can't meet camel case.
#![allow(non_camel_case_types)]
// This crate is the C binding for the OpenDAL project.
// Nearly all the functions exposed to C FFI are unsafe.
#![allow(clippy::missing_safety_doc)]
// Allow unknown cfgs like `cbindgen` used in cfg_attr for header generation.
#![allow(unexpected_cfgs)]

//! The Apache OpenDAL C binding.
//!
//! The OpenDAL C binding allows users to utilize the OpenDAL's amazing storage accessing capability
//! in the C programming language.
//!
//! For examples, you may see the examples subdirectory

use std::ffi::c_char;

#[cfg(feature = "b2-behavior-diagnostics")]
#[path = "../tests/b2_behavior/observer.rs"]
mod b2_behavior;

mod cancel;
pub use cancel::opendal_cancel_token;

mod error;
pub use error::opendal_code;
pub use error::opendal_error;

mod lister;
pub use lister::opendal_lister;

mod logging;
pub use logging::opendal_log_callback;
pub use logging::opendal_logging_init;

mod layer;
pub use layer::opendal_operator_layers;

mod metadata;
pub use metadata::opendal_metadata;
pub use metadata::opendal_metadata_user_metadata;
pub use metadata::opendal_metadata_user_metadata_pair;

mod operator;
pub use operator::opendal_operator;

mod operator_info;

mod capability;
pub use capability::*;

mod presign;
pub use presign::opendal_http_header_pair;
pub use presign::opendal_presigned_request;

// cbindgen writes functions in module order, so `buffer`, the generated
// `options`, and `types` stay in this order to keep the order of opendal.h.
mod buffer;
pub use buffer::opendal_bytes;

mod options;
pub use options::opendal_copy_options;
pub use options::opendal_delete_options;
pub use options::opendal_deleter_options;
pub use options::opendal_list_options;
pub use options::opendal_read_options;
pub use options::opendal_reader_options;
pub use options::opendal_rename_options;
pub use options::opendal_restore_options;
pub use options::opendal_stat_options;
pub use options::opendal_write_options;

mod types;
pub use types::opendal_operator_options;
pub use types::opendal_write_user_metadata_pair;

mod entry;
pub use entry::opendal_entry;

mod reader;
pub use reader::opendal_reader;

mod writer;
pub use writer::opendal_writer;

mod copier;
pub use copier::opendal_copier;

mod deleter;
pub use deleter::opendal_deleter;

/// Returns the C ABI version. Released ABI versions change on incompatible
/// changes, including changes to exported struct layouts. Pre-release builds
/// can report the same version across incompatible changes.
#[no_mangle]
pub extern "C" fn opendal_c_abi_version() -> u32 {
    2
}

/// Returns the size in bytes of the library's `opendal_capability` struct.
#[no_mangle]
pub extern "C" fn opendal_c_capability_size() -> usize {
    std::mem::size_of::<opendal_capability>()
}

/// Returns the compiled OpenDAL core version as a NUL-terminated string.
///
/// The library owns the read-only string. It remains valid while the library
/// is loaded.
#[no_mangle]
pub extern "C" fn opendal_c_version() -> *const c_char {
    const VERSION: &str = opendal::raw::VERSION;
    static C_VERSION: [u8; VERSION.len() + 1] = {
        let mut bytes = [0; VERSION.len() + 1];
        let (version, _) = bytes.split_at_mut(VERSION.len());
        version.copy_from_slice(VERSION.as_bytes());
        bytes
    };
    C_VERSION.as_ptr().cast()
}
