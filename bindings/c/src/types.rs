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

use std::collections::HashMap;
use std::ffi::c_void;
use std::os::raw::c_char;

use opendal::Timestamp;
use opendal::{Error, ErrorKind};

/// \brief A key-value pair for write and copy user metadata.
///
/// `opendal_write_options_set_user_metadata()` and `opendal_copy_options_set_user_metadata()`
/// copy the array and its strings before returning. Both setters skip pairs
/// whose `key` or `value` is NULL.
#[repr(C)]
pub struct opendal_write_user_metadata_pair {
    /// The metadata key as a nul-terminated UTF-8 string.
    pub key: *const c_char,
    /// The metadata value as a nul-terminated UTF-8 string.
    pub value: *const c_char,
}

pub(crate) fn parse_timestamp(
    millis: Option<i64>,
    field: &str,
) -> opendal::Result<Option<Timestamp>> {
    let Some(millis) = millis else {
        return Ok(None);
    };
    Timestamp::from_millisecond(millis)
        .map(Some)
        .map_err(|err| {
            Error::new(
                ErrorKind::ConfigInvalid,
                format!("invalid {field} timestamp '{millis}' ms"),
            )
            .set_source(err)
        })
}

/// \brief The configuration for the initialization of opendal_operator.
///
/// \note This is also a heap-allocated struct, please free it after you use it
///
/// @see opendal_operator_new has an example of using opendal_operator_options
/// @see opendal_operator_options_new This function construct the operator
/// @see opendal_operator_options_free This function frees the heap memory of the operator
/// @see opendal_operator_options_set This function allow you to set the options
#[repr(C)]
pub struct opendal_operator_options {
    /// The pointer to the HashMap<String, String> in the Rust code.
    /// Only touch this on judging whether it is NULL.
    inner: *mut c_void,
}

impl opendal_operator_options {
    pub(crate) fn deref(&self) -> &HashMap<String, String> {
        // Safety: the inner should never be null once constructed
        // The use-after-free is undefined behavior
        unsafe { &*(self.inner as *mut HashMap<String, String>) }
    }

    pub(crate) fn deref_mut(&mut self) -> &mut HashMap<String, String> {
        // Safety: the inner should never be null once constructed
        // The use-after-free is undefined behavior
        unsafe { &mut *(self.inner as *mut HashMap<String, String>) }
    }
}

impl opendal_operator_options {
    /// \brief Construct a heap-allocated opendal_operator_options
    ///
    /// @return An empty opendal_operator_option, which could be set by
    /// opendal_operator_option_set().
    ///
    /// @see opendal_operator_option_set
    #[no_mangle]
    pub extern "C" fn opendal_operator_options_new() -> *mut Self {
        let map: HashMap<String, String> = HashMap::default();
        let options = Self {
            inner: Box::into_raw(Box::new(map)) as _,
        };
        Box::into_raw(Box::new(options))
    }

    /// \brief Set a Key-Value pair inside opendal_operator_options
    ///
    /// # Safety
    ///
    /// This function is unsafe because it dereferences and casts the raw pointers
    /// Make sure the pointer of `key` and `value` point to a valid string.
    ///
    /// # Example
    ///
    /// ```C
    /// opendal_operator_options *options = opendal_operator_options_new();
    /// opendal_operator_options_set(options, "root", "/myroot");
    ///
    /// // .. use your opendal_operator_options
    ///
    /// opendal_operator_options_free(options);
    /// ```
    #[no_mangle]
    pub unsafe extern "C" fn opendal_operator_options_set(
        opts: *mut opendal_operator_options,
        key: *const c_char,
        value: *const c_char,
    ) {
        if opts.is_null() || (*opts).inner.is_null() || key.is_null() || value.is_null() {
            return;
        }
        let k = unsafe { std::ffi::CStr::from_ptr(key) }
            .to_str()
            .unwrap()
            .to_string();
        let v = unsafe { std::ffi::CStr::from_ptr(value) }
            .to_str()
            .unwrap()
            .to_string();
        (*opts).deref_mut().insert(k, v);
    }

    /// \brief Free the allocated memory used by [`opendal_operator_options`]
    #[no_mangle]
    pub unsafe extern "C" fn opendal_operator_options_free(ptr: *mut opendal_operator_options) {
        unsafe {
            if !ptr.is_null() {
                drop(Box::from_raw((*ptr).inner as *mut HashMap<String, String>));
                drop(Box::from_raw(ptr));
            }
        }
    }
}

#[cfg(test)]
mod option_tests {
    use std::ffi::CString;

    use opendal::options;

    use super::*;
    use crate::error::{opendal_code, opendal_error};
    use crate::operator::{
        opendal_operator, opendal_operator_read_with, opendal_operator_reader_with,
        opendal_operator_stat_with,
    };
    use crate::{
        opendal_bytes, opendal_copy_options, opendal_delete_options, opendal_list_options,
        opendal_read_options, opendal_reader_options, opendal_restore_options,
        opendal_stat_options, opendal_write_options,
    };

    #[test]
    fn test_list_options_to_core() {
        unsafe {
            let opts = opendal_list_options::opendal_list_options_new();
            assert_eq!((*opts).to_core(), options::ListOptions::default());

            // A limit of 0 means unset, also when it is set explicitly.
            opendal_list_options::opendal_list_options_set_limit(opts, 0);
            assert_eq!((*opts).to_core().limit, None);

            let start_after = CString::new("dir/a").unwrap();
            opendal_list_options::opendal_list_options_set_recursive(opts, true);
            opendal_list_options::opendal_list_options_set_limit(opts, 2);
            opendal_list_options::opendal_list_options_set_start_after(opts, start_after.as_ptr());
            opendal_list_options::opendal_list_options_set_versions(opts, true);
            opendal_list_options::opendal_list_options_set_deleted(opts, true);
            let glob = CString::new("**/*.txt").unwrap();
            opendal_list_options::opendal_list_options_set_glob(opts, glob.as_ptr());
            drop(glob);
            assert_eq!((*opts).to_core(), {
                let mut options = options::ListOptions::default();
                options.recursive = true;
                options.limit = Some(2);
                options.start_after = Some("dir/a".to_string());
                options.versions = true;
                options.deleted = true;
                options.glob = Some("**/*.txt".to_string());
                options
            });

            opendal_list_options::opendal_list_options_set_glob(opts, std::ptr::null());
            assert_eq!((*opts).to_core().glob, None);
            opendal_list_options::opendal_list_options_free(opts);
        }
    }

    #[test]
    fn test_stat_options_to_core() {
        unsafe {
            let opts = opendal_stat_options::opendal_stat_options_new();
            assert_eq!((*opts).to_core().unwrap(), options::StatOptions::default());

            let version = CString::new("v1").unwrap();
            let if_match = CString::new("\"m\"").unwrap();
            let if_none_match = CString::new("\"n\"").unwrap();
            let content_type = CString::new("text/plain").unwrap();
            let cache_control = CString::new("no-cache").unwrap();
            let content_disposition = CString::new("attachment").unwrap();
            opendal_stat_options::opendal_stat_options_set_version(opts, version.as_ptr());
            opendal_stat_options::opendal_stat_options_set_if_match(opts, if_match.as_ptr());
            opendal_stat_options::opendal_stat_options_set_if_none_match(
                opts,
                if_none_match.as_ptr(),
            );
            opendal_stat_options::opendal_stat_options_set_if_version_match(opts, c"v2".as_ptr());
            opendal_stat_options::opendal_stat_options_set_if_version_not_match(
                opts,
                c"v3".as_ptr(),
            );
            opendal_stat_options::opendal_stat_options_set_if_modified_since(
                opts,
                1_700_000_000_123,
            );
            opendal_stat_options::opendal_stat_options_set_if_unmodified_since(opts, -1);
            opendal_stat_options::opendal_stat_options_set_override_content_type(
                opts,
                content_type.as_ptr(),
            );
            opendal_stat_options::opendal_stat_options_set_override_cache_control(
                opts,
                cache_control.as_ptr(),
            );
            opendal_stat_options::opendal_stat_options_set_override_content_disposition(
                opts,
                content_disposition.as_ptr(),
            );
            opendal_stat_options::opendal_stat_options_set_checksum(opts, true);
            assert_eq!((*opts).to_core().unwrap(), {
                let mut options = options::StatOptions::default();
                options.version = Some("v1".to_string());
                options.if_match = Some("\"m\"".to_string());
                options.if_none_match = Some("\"n\"".to_string());
                options.if_version_match = Some("v2".to_string());
                options.if_version_not_match = Some("v3".to_string());
                options.if_modified_since =
                    Some(Timestamp::from_millisecond(1_700_000_000_123).unwrap());
                options.if_unmodified_since = Some(Timestamp::from_millisecond(-1).unwrap());
                options.override_content_type = Some("text/plain".to_string());
                options.override_cache_control = Some("no-cache".to_string());
                options.override_content_disposition = Some("attachment".to_string());
                options.checksum = true;
                options
            });

            opendal_stat_options::opendal_stat_options_set_checksum(opts, false);
            assert!(!(*opts).to_core().unwrap().checksum);
            opendal_stat_options::opendal_stat_options_free(opts);
            assert_eq!(version.to_str().unwrap(), "v1");
            assert_eq!(content_disposition.to_str().unwrap(), "attachment");
        }
    }

    #[test]
    fn test_deleter_concurrent_dispatch() {
        use crate::operator::opendal_operator_deleter_with_options;
        use crate::{opendal_deleter, opendal_deleter_options};

        // Reject background work so concurrent dispatch is observable without timing races.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let op = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let ctx = op.context().with_executor(opendal::Executor::with(()));
        let op = opendal_operator::from_operator(rt.handle().clone(), op.with_context(ctx));
        unsafe {
            let opts = opendal_deleter_options::opendal_deleter_options_new();
            assert_eq!((*opts).to_core(), options::DeleterOptions::default());
            for concurrent in [1, 4, 0] {
                opendal_deleter_options::opendal_deleter_options_set_concurrent(opts, concurrent);
                assert_eq!((*opts).to_core(), {
                    let mut options = options::DeleterOptions::default();
                    options.concurrent = concurrent;
                    options
                });
                let mut deleter = std::ptr::null_mut();
                let err = opendal_operator_deleter_with_options(
                    &*op,
                    opts,
                    std::ptr::null(),
                    &mut deleter,
                );
                assert!(err.is_null());
                assert!(!deleter.is_null());
                let err = (*deleter).opendal_deleter_delete(c"file".as_ptr());
                if concurrent > 1 {
                    assert!(!err.is_null());
                    assert_eq!((*err).code(), opendal_code::OPENDAL_UNEXPECTED);
                    opendal_error::opendal_error_free(err);
                } else {
                    assert!(err.is_null());
                    assert!((*deleter).opendal_deleter_flush().is_null());
                }
                opendal_deleter::opendal_deleter_free(deleter);
            }
            opendal_deleter_options::opendal_deleter_options_free(opts);
            opendal_operator::opendal_operator_free(op);
        }
    }

    #[test]
    fn test_restore_options_to_core() {
        let opts = opendal_restore_options::opendal_restore_options_new();
        // SAFETY: The handle stays live until free and the setters copy their inputs.
        unsafe {
            assert_eq!((*opts).to_core(), options::RestoreOptions::default());
            let version = CString::new("v1").unwrap();
            opendal_restore_options::opendal_restore_options_set_version(opts, version.as_ptr());
            drop(version);
            opendal_restore_options::opendal_restore_options_set_if_not_exists(opts, true);
            assert_eq!((*opts).to_core(), {
                let mut options = options::RestoreOptions::default();
                options.version = Some("v1".to_owned());
                options.if_not_exists = true;
                options
            });
            opendal_restore_options::opendal_restore_options_set_version(opts, c"".as_ptr());
            assert_eq!((*opts).to_core().version.as_deref(), Some(""));
            opendal_restore_options::opendal_restore_options_set_version(opts, std::ptr::null());
            opendal_restore_options::opendal_restore_options_set_if_not_exists(opts, false);
            assert_eq!((*opts).to_core(), options::RestoreOptions::default());
            opendal_restore_options::opendal_restore_options_free(opts);
        }
    }

    #[test]
    fn test_delete_options_to_core() {
        unsafe {
            let opts = opendal_delete_options::opendal_delete_options_new();
            assert_eq!((*opts).to_core(), options::DeleteOptions::default());

            // The setter stores its own copy, so the caller's string may go
            // away before the conversion.
            let version = CString::new("v1").unwrap();
            opendal_delete_options::opendal_delete_options_set_version(opts, version.as_ptr());
            drop(version);
            opendal_delete_options::opendal_delete_options_set_recursive(opts, true);
            opendal_delete_options::opendal_delete_options_set_if_match(opts, c"\"a\"".as_ptr());
            opendal_delete_options::opendal_delete_options_set_if_none_match(
                opts,
                c"\"b\"".as_ptr(),
            );
            opendal_delete_options::opendal_delete_options_set_if_version_match(
                opts,
                c"v2".as_ptr(),
            );
            opendal_delete_options::opendal_delete_options_set_if_version_not_match(
                opts,
                c"v3".as_ptr(),
            );
            assert_eq!((*opts).to_core(), {
                let mut options = options::DeleteOptions::default();
                options.version = Some("v1".to_string());
                options.recursive = true;
                options.if_match = Some("\"a\"".to_string());
                options.if_none_match = Some("\"b\"".to_string());
                options.if_version_match = Some("v2".to_string());
                options.if_version_not_match = Some("v3".to_string());
                options.if_not_changed = None;
                options
            });

            opendal_delete_options::opendal_delete_options_set_recursive(opts, false);
            assert!(!(*opts).to_core().recursive);

            opendal_delete_options::opendal_delete_options_free(opts);
        }
    }

    #[test]
    fn test_read_options_to_core() {
        use opendal::BytesRange;

        unsafe {
            let opts = opendal_read_options::opendal_read_options_new();
            assert_eq!((*opts).to_core().unwrap(), options::ReadOptions::default());

            let version = CString::new("v1").unwrap();
            let if_match = CString::new("\"m\"").unwrap();
            let if_none_match = CString::new("\"n\"").unwrap();
            let content_type = CString::new("text/plain").unwrap();
            let cache_control = CString::new("no-cache").unwrap();
            let content_disposition = CString::new("attachment").unwrap();
            opendal_read_options::opendal_read_options_set_range(opts, 2, 3);
            opendal_read_options::opendal_read_options_set_limit(opts, (1 << 32) + 3);
            opendal_read_options::opendal_read_options_set_version(opts, version.as_ptr());
            opendal_read_options::opendal_read_options_set_if_match(opts, if_match.as_ptr());
            opendal_read_options::opendal_read_options_set_if_none_match(
                opts,
                if_none_match.as_ptr(),
            );
            opendal_read_options::opendal_read_options_set_if_version_match(opts, c"v2".as_ptr());
            opendal_read_options::opendal_read_options_set_if_version_not_match(
                opts,
                c"v3".as_ptr(),
            );
            opendal_read_options::opendal_read_options_set_if_modified_since(
                opts,
                1_700_000_000_123,
            );
            opendal_read_options::opendal_read_options_set_if_unmodified_since(opts, -1);
            opendal_read_options::opendal_read_options_set_concurrent(opts, 4);
            opendal_read_options::opendal_read_options_set_chunk(opts, 1024);
            opendal_read_options::opendal_read_options_set_content_length_hint(opts, 4096);
            opendal_read_options::opendal_read_options_set_override_content_type(
                opts,
                content_type.as_ptr(),
            );
            opendal_read_options::opendal_read_options_set_override_cache_control(
                opts,
                cache_control.as_ptr(),
            );
            opendal_read_options::opendal_read_options_set_override_content_disposition(
                opts,
                content_disposition.as_ptr(),
            );
            assert_eq!((*opts).to_core().unwrap(), {
                let mut options = options::ReadOptions::default();
                options.range = BytesRange::new(2, Some(3));
                options.limit = Some((1 << 32) + 3);
                options.version = Some("v1".to_string());
                options.if_match = Some("\"m\"".to_string());
                options.if_none_match = Some("\"n\"".to_string());
                options.if_version_match = Some("v2".to_string());
                options.if_version_not_match = Some("v3".to_string());
                options.if_modified_since =
                    Some(Timestamp::from_millisecond(1_700_000_000_123).unwrap());
                options.if_unmodified_since = Some(Timestamp::from_millisecond(-1).unwrap());
                options.content_length_hint = Some(4096);
                options.concurrent = 4;
                options.chunk = Some(1024);
                options.override_content_type = Some("text/plain".to_string());
                options.override_cache_control = Some("no-cache".to_string());
                options.override_content_disposition = Some("attachment".to_string());
                options.checksum = false;
                options
            });

            // A range from an offset has no length, and a zero chunk or
            // content length hint is still set.
            opendal_read_options::opendal_read_options_set_range_from(opts, 7);
            opendal_read_options::opendal_read_options_set_chunk(opts, 0);
            opendal_read_options::opendal_read_options_set_content_length_hint(opts, 0);
            opendal_read_options::opendal_read_options_set_limit(opts, 0);
            let core = (*opts).to_core().unwrap();
            assert_eq!(core.range, BytesRange::new(7, None));
            assert_eq!(core.limit, Some(0));
            assert_eq!((core.chunk, core.content_length_hint), (Some(0), Some(0)));
            opendal_read_options::opendal_read_options_set_range_suffix(opts, u64::MAX);
            assert_eq!(
                (*opts).to_core().unwrap().range,
                BytesRange::suffix(u64::MAX)
            );
            opendal_read_options::opendal_read_options_set_range_from(opts, 0);
            assert_eq!((*opts).to_core().unwrap().range, BytesRange::default());
            opendal_read_options::opendal_read_options_set_range(opts, 0, 0);
            assert_eq!(
                (*opts).to_core().unwrap().range,
                BytesRange::new(0, Some(0))
            );

            opendal_read_options::opendal_read_options_free(opts);
        }
    }

    #[test]
    fn test_reader_options_to_core() {
        unsafe {
            let opts = opendal_reader_options::opendal_reader_options_new();
            assert_eq!(
                (*opts).to_core().unwrap(),
                options::ReaderOptions::default()
            );

            let version = CString::new("v1").unwrap();
            let if_match = CString::new("\"m\"").unwrap();
            let if_none_match = CString::new("\"n\"").unwrap();
            opendal_reader_options::opendal_reader_options_set_version(opts, version.as_ptr());
            opendal_reader_options::opendal_reader_options_set_if_match(opts, if_match.as_ptr());
            opendal_reader_options::opendal_reader_options_set_if_none_match(
                opts,
                if_none_match.as_ptr(),
            );
            opendal_reader_options::opendal_reader_options_set_if_version_match(
                opts,
                c"v2".as_ptr(),
            );
            opendal_reader_options::opendal_reader_options_set_if_version_not_match(
                opts,
                c"v3".as_ptr(),
            );
            opendal_reader_options::opendal_reader_options_set_if_modified_since(
                opts,
                1_700_000_000_123,
            );
            opendal_reader_options::opendal_reader_options_set_if_unmodified_since(opts, -1);
            opendal_reader_options::opendal_reader_options_set_content_length_hint(opts, 4096);
            opendal_reader_options::opendal_reader_options_set_concurrent(opts, 4);
            opendal_reader_options::opendal_reader_options_set_chunk(opts, 1024);
            opendal_reader_options::opendal_reader_options_set_prefetch(opts, 3);
            assert_eq!((*opts).to_core().unwrap(), {
                let mut options = options::ReaderOptions::default();
                options.version = Some("v1".to_string());
                options.if_match = Some("\"m\"".to_string());
                options.if_none_match = Some("\"n\"".to_string());
                options.if_version_match = Some("v2".to_string());
                options.if_version_not_match = Some("v3".to_string());
                options.if_modified_since =
                    Some(Timestamp::from_millisecond(1_700_000_000_123).unwrap());
                options.if_unmodified_since = Some(Timestamp::from_millisecond(-1).unwrap());
                options.content_length_hint = Some(4096);
                options.concurrent = 4;
                options.chunk = Some(1024);
                options.prefetch = 3;
                options.checksum = false;
                options
            });

            // A zero chunk or content length hint is still set.
            opendal_reader_options::opendal_reader_options_set_chunk(opts, 0);
            opendal_reader_options::opendal_reader_options_set_content_length_hint(opts, 0);
            let core = (*opts).to_core().unwrap();
            assert_eq!((core.chunk, core.content_length_hint), (Some(0), Some(0)));
            opendal_reader_options::opendal_reader_options_set_version(opts, std::ptr::null());
            assert_eq!((*opts).to_core().unwrap().version, None);

            opendal_reader_options::opendal_reader_options_free(opts);
        }
    }

    #[test]
    fn test_write_checksum_owns_digest() {
        use opendal::{Checksum, ChecksumAlgo, WriteChecksum};
        use opendal_write_options as Options;

        unsafe {
            let opts = Options::opendal_write_options_new();
            let set = Options::opendal_write_options_set_checksum;
            assert!(set(opts, c"any".as_ptr(), std::ptr::null(), 0).is_null());
            assert_eq!((*opts).to_core().checksum, Some(WriteChecksum::Any));
            for (name, algo) in [
                (c"crc32c", ChecksumAlgo::Crc32c),
                (c"crc64nvme", ChecksumAlgo::Crc64Nvme),
                (c"crc64ecma", ChecksumAlgo::Crc64Ecma),
                (c"md5", ChecksumAlgo::Md5),
                (c"sha1", ChecksumAlgo::Sha1),
                (c"sha256", ChecksumAlgo::Sha256),
            ] {
                assert!(set(opts, name.as_ptr(), std::ptr::null(), 0).is_null());
                assert_eq!((*opts).to_core().checksum, Some(WriteChecksum::Algo(algo)));
                let mut digest = vec![0; algo.digest_len()];
                assert!(set(opts, name.as_ptr(), digest.as_ptr(), digest.len()).is_null());
                digest.fill(1);
                assert_eq!(
                    (*opts).to_core().checksum,
                    Some(WriteChecksum::Expected(Checksum::new(
                        algo,
                        vec![0; algo.digest_len()]
                    )))
                );
            }
            Options::opendal_write_options_free(opts);
        }
    }

    #[test]
    fn test_write_options_to_core() {
        unsafe {
            let opts = opendal_write_options::opendal_write_options_new();
            assert_eq!((*opts).to_core(), options::WriteOptions::default());

            let cache_control = CString::new("max-age=60").unwrap();
            let content_type = CString::new("text/plain").unwrap();
            let content_disposition = CString::new("attachment").unwrap();
            let content_encoding = CString::new("gzip").unwrap();
            let content_language = CString::new("fr-CA, en").unwrap();
            let if_match = CString::new("\"m\"").unwrap();
            let if_none_match = CString::new("\"n\"").unwrap();
            let [a, b, one, two] = ["a", "b", "1", "2"].map(|s| CString::new(s).unwrap());
            // NULL halves are skipped, and the later `a` replaces the earlier.
            let pairs = [
                (a.as_ptr(), one.as_ptr()),
                (b.as_ptr(), std::ptr::null()),
                (std::ptr::null(), two.as_ptr()),
                (a.as_ptr(), two.as_ptr()),
            ]
            .map(|(key, value)| opendal_write_user_metadata_pair { key, value });
            opendal_write_options::opendal_write_options_set_append(opts, true);
            opendal_write_options::opendal_write_options_set_cache_control(
                opts,
                cache_control.as_ptr(),
            );
            opendal_write_options::opendal_write_options_set_content_type(
                opts,
                content_type.as_ptr(),
            );
            opendal_write_options::opendal_write_options_set_content_disposition(
                opts,
                content_disposition.as_ptr(),
            );
            opendal_write_options::opendal_write_options_set_content_encoding(
                opts,
                content_encoding.as_ptr(),
            );
            opendal_write_options::opendal_write_options_set_content_language(
                opts,
                content_language.as_ptr(),
            );
            opendal_write_options::opendal_write_options_set_if_match(opts, if_match.as_ptr());
            opendal_write_options::opendal_write_options_set_if_none_match(
                opts,
                if_none_match.as_ptr(),
            );
            opendal_write_options::opendal_write_options_set_if_version_match(opts, c"v1".as_ptr());
            opendal_write_options::opendal_write_options_set_if_version_not_match(
                opts,
                c"v2".as_ptr(),
            );
            opendal_write_options::opendal_write_options_set_if_not_exists(opts, true);
            opendal_write_options::opendal_write_options_set_concurrent(opts, 4);
            opendal_write_options::opendal_write_options_set_chunk(opts, 1024);
            opendal_write_options::opendal_write_options_set_user_metadata(
                opts,
                pairs.as_ptr(),
                pairs.len(),
            );
            assert_eq!((*opts).to_core(), {
                let mut options = options::WriteOptions::default();
                options.append = true;
                options.cache_control = Some("max-age=60".to_string());
                options.content_type = Some("text/plain".to_string());
                options.content_disposition = Some("attachment".to_string());
                options.content_encoding = Some("gzip".to_string());
                options.content_language = Some("fr-CA, en".to_string());
                options.user_metadata = Some(HashMap::from([("a".to_string(), "2".to_string())]));
                options.if_match = Some("\"m\"".to_string());
                options.if_none_match = Some("\"n\"".to_string());
                options.if_version_match = Some("v1".to_string());
                options.if_version_not_match = Some("v2".to_string());
                options.if_not_exists = true;
                options.concurrent = 4;
                options.chunk = Some(1024);
                options
            });

            for nanos in [1, u64::MAX, 0] {
                opendal_write_options::opendal_write_options_set_expires(opts, nanos);
                assert_eq!(
                    (*opts).to_core().expires.unwrap().as_nanos(),
                    u128::from(nanos)
                );
            }

            // A zero chunk is still set, and pairs that are all skipped still
            // set an empty map.
            opendal_write_options::opendal_write_options_set_chunk(opts, 0);
            opendal_write_options::opendal_write_options_set_user_metadata(
                opts,
                pairs[1..].as_ptr(),
                2,
            );
            let core = (*opts).to_core();
            assert_eq!(core.chunk, Some(0));
            assert_eq!(core.user_metadata, Some(HashMap::new()));
            // NULL pairs or a length of 0 leave user metadata unset.
            for (pairs, len) in [(std::ptr::null(), 4), (pairs.as_ptr(), 0)] {
                opendal_write_options::opendal_write_options_set_user_metadata(opts, pairs, len);
                assert_eq!((*opts).to_core().user_metadata, None);
            }
            opendal_write_options::opendal_write_options_set_content_type(opts, std::ptr::null());
            assert_eq!((*opts).to_core().content_type, None);

            opendal_write_options::opendal_write_options_free(opts);
        }
    }

    #[test]
    fn test_copy_options_to_core() {
        unsafe {
            let opts = opendal_copy_options::opendal_copy_options_new();
            assert_eq!((*opts).to_core(), options::CopyOptions::default());

            let if_match = CString::new("\"m\"").unwrap();
            let source_version = CString::new("v1").unwrap();
            opendal_copy_options::opendal_copy_options_set_if_not_exists(opts, true);
            opendal_copy_options::opendal_copy_options_set_if_match(opts, if_match.as_ptr());
            opendal_copy_options::opendal_copy_options_set_source_version(
                opts,
                source_version.as_ptr(),
            );
            opendal_copy_options::opendal_copy_options_set_source_content_length_hint(opts, 4096);
            opendal_copy_options::opendal_copy_options_set_concurrent(opts, 4);
            opendal_copy_options::opendal_copy_options_set_chunk(opts, 1024);
            opendal_copy_options::opendal_copy_options_set_replace_metadata(opts, true);
            opendal_copy_options::opendal_copy_options_set_if_none_match(opts, c"\"b\"".as_ptr());
            opendal_copy_options::opendal_copy_options_set_if_version_match(opts, c"v2".as_ptr());
            opendal_copy_options::opendal_copy_options_set_if_version_not_match(
                opts,
                c"v3".as_ptr(),
            );
            opendal_copy_options::opendal_copy_options_set_content_type(
                opts,
                c"text/html".as_ptr(),
            );
            opendal_copy_options::opendal_copy_options_set_content_language(
                opts,
                c"fr-CA".as_ptr(),
            );
            opendal_copy_options::opendal_copy_options_set_content_disposition(
                opts,
                c"inline".as_ptr(),
            );
            opendal_copy_options::opendal_copy_options_set_content_encoding(opts, c"gzip".as_ptr());
            opendal_copy_options::opendal_copy_options_set_cache_control(
                opts,
                c"max-age=3600".as_ptr(),
            );
            let pairs = [
                (c"channel".as_ptr(), c"staging".as_ptr()),
                (c"channel".as_ptr(), c"stable".as_ptr()),
                (c"ignored".as_ptr(), std::ptr::null()),
                (std::ptr::null(), c"ignored".as_ptr()),
            ]
            .map(|(key, value)| opendal_write_user_metadata_pair { key, value });
            opendal_copy_options::opendal_copy_options_set_user_metadata(
                opts,
                pairs.as_ptr(),
                pairs.len(),
            );
            assert_eq!((*opts).to_core(), {
                let mut options = options::CopyOptions::default();
                options.if_not_exists = true;
                options.if_match = Some("\"m\"".to_string());
                options.source_version = Some("v1".to_string());
                options.replace_metadata = true;
                options.user_metadata = Some(HashMap::from([(
                    "channel".to_string(),
                    "stable".to_string(),
                )]));
                options.source_content_length_hint = Some(4096);
                options.concurrent = 4;
                options.chunk = Some(1024);
                options.if_none_match = Some("\"b\"".to_string());
                options.if_version_match = Some("v2".to_string());
                options.if_version_not_match = Some("v3".to_string());
                options.content_type = Some("text/html".to_string());
                options.content_language = Some("fr-CA".to_string());
                options.content_disposition = Some("inline".to_string());
                options.content_encoding = Some("gzip".to_string());
                options.cache_control = Some("max-age=3600".to_string());
                options
            });

            opendal_copy_options::opendal_copy_options_set_user_metadata(opts, pairs.as_ptr(), 0);
            assert_eq!((*opts).to_core().user_metadata, Some(HashMap::new()));
            opendal_copy_options::opendal_copy_options_set_user_metadata(opts, std::ptr::null(), 0);
            assert_eq!((*opts).to_core().user_metadata, None);

            // A zero hint and a zero chunk are still set.
            opendal_copy_options::opendal_copy_options_set_source_content_length_hint(opts, 0);
            opendal_copy_options::opendal_copy_options_set_chunk(opts, 0);
            let core = (*opts).to_core();
            assert_eq!(core.source_content_length_hint, Some(0));
            assert_eq!(core.chunk, Some(0));
            opendal_copy_options::opendal_copy_options_set_if_match(opts, std::ptr::null());
            opendal_copy_options::opendal_copy_options_set_source_version(opts, std::ptr::null());
            opendal_copy_options::opendal_copy_options_set_replace_metadata(opts, false);
            let core = (*opts).to_core();
            assert_eq!((core.if_match, core.source_version), (None, None));
            assert!(!core.replace_metadata);

            opendal_copy_options::opendal_copy_options_free(opts);
        }
    }

    #[test]
    fn test_operator_options_set_null_guards() {
        unsafe {
            let key = CString::new("root").unwrap();
            let val = CString::new("/myroot").unwrap();

            // NULL opts must be a no-op without UB.
            opendal_operator_options::opendal_operator_options_set(
                std::ptr::null_mut(),
                key.as_ptr(),
                val.as_ptr(),
            );

            // NULL inner must also be a no-op without UB.
            let mut empty_inner = opendal_operator_options {
                inner: std::ptr::null_mut(),
            };
            opendal_operator_options::opendal_operator_options_set(
                &mut empty_inner,
                key.as_ptr(),
                val.as_ptr(),
            );

            let opts = opendal_operator_options::opendal_operator_options_new();
            opendal_operator_options::opendal_operator_options_set(
                opts,
                std::ptr::null(),
                val.as_ptr(),
            );
            opendal_operator_options::opendal_operator_options_set(
                opts,
                key.as_ptr(),
                std::ptr::null(),
            );
            assert!((*opts).deref().is_empty());

            opendal_operator_options::opendal_operator_options_set(
                opts,
                key.as_ptr(),
                val.as_ptr(),
            );
            assert_eq!(
                (*opts).deref().get("root").map(String::as_str),
                Some("/myroot")
            );

            opendal_operator_options::opendal_operator_options_free(opts);
        }
    }

    #[test]
    fn test_out_of_range_conditional_timestamps_rejected() {
        // End-to-end FFI calls return OPENDAL_CONFIG_INVALID and initialize out params.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let op = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        runtime
            .block_on(op.write("test", "hello"))
            .expect("seed test object");
        let c_op = opendal_operator::from_operator(runtime.handle().clone(), op);
        let path = CString::new("test").unwrap();

        unsafe {
            let stat = opendal_stat_options::opendal_stat_options_new();
            let mut meta = std::ptr::dangling_mut();
            let err = opendal_operator_stat_with(&*c_op, path.as_ptr(), stat, &mut meta);
            assert!(err.is_null());
            assert!(!meta.is_null());
            crate::metadata::opendal_metadata::opendal_metadata_free(meta);

            // Out-of-range timestamps must be rejected as ConfigInvalid instead of
            // being silently dropped and letting the request succeed unconditionally.
            opendal_stat_options::opendal_stat_options_set_if_modified_since(stat, i64::MAX);
            let mut meta = std::ptr::dangling_mut();
            let err = opendal_operator_stat_with(&*c_op, path.as_ptr(), stat, &mut meta);
            assert!(!err.is_null());
            assert_eq!((*err).code(), opendal_code::OPENDAL_CONFIG_INVALID);
            assert!(meta.is_null());
            opendal_error::opendal_error_free(err);

            let valid_ms = 1_700_000_000_000;
            opendal_stat_options::opendal_stat_options_set_if_modified_since(stat, valid_ms);
            opendal_stat_options::opendal_stat_options_set_if_unmodified_since(stat, i64::MIN);
            assert_eq!(
                (*stat).to_core().unwrap_err().kind(),
                ErrorKind::ConfigInvalid
            );
            opendal_stat_options::opendal_stat_options_set_if_unmodified_since(stat, valid_ms);
            let parsed = (*stat).to_core().unwrap();
            let valid = Some(Timestamp::from_millisecond(valid_ms).unwrap());
            assert_eq!(parsed.if_modified_since, valid);
            assert_eq!(parsed.if_unmodified_since, valid);
            opendal_stat_options::opendal_stat_options_free(stat);

            let read = opendal_read_options::opendal_read_options_new();
            opendal_read_options::opendal_read_options_set_if_modified_since(read, i64::MAX);
            assert_eq!(
                (*read).to_core().unwrap_err().kind(),
                ErrorKind::ConfigInvalid
            );
            opendal_read_options::opendal_read_options_set_if_modified_since(read, valid_ms);
            opendal_read_options::opendal_read_options_set_if_unmodified_since(read, i64::MIN);
            let mut bytes = opendal_bytes {
                data: std::ptr::dangling_mut(),
                len: 99,
                capacity: 99,
            };
            let err = opendal_operator_read_with(&*c_op, path.as_ptr(), read, &mut bytes);
            opendal_read_options::opendal_read_options_free(read);
            assert!(!err.is_null());
            assert_eq!((*err).code(), opendal_code::OPENDAL_CONFIG_INVALID);
            assert!(bytes.data.is_null());
            assert_eq!(bytes.len, 0);
            opendal_error::opendal_error_free(err);

            let reader = opendal_reader_options::opendal_reader_options_new();
            opendal_reader_options::opendal_reader_options_set_if_modified_since(reader, i64::MAX);
            assert_eq!(
                (*reader).to_core().unwrap_err().kind(),
                ErrorKind::ConfigInvalid
            );
            opendal_reader_options::opendal_reader_options_set_if_modified_since(reader, valid_ms);
            opendal_reader_options::opendal_reader_options_set_if_unmodified_since(
                reader,
                i64::MIN,
            );
            let mut reader_ptr = std::ptr::dangling_mut();
            let err = opendal_operator_reader_with(&*c_op, path.as_ptr(), reader, &mut reader_ptr);
            opendal_reader_options::opendal_reader_options_free(reader);
            assert!(!err.is_null());
            assert_eq!((*err).code(), opendal_code::OPENDAL_CONFIG_INVALID);
            assert!(reader_ptr.is_null());
            opendal_error::opendal_error_free(err);

            opendal_operator::opendal_operator_free(c_op);
        }
    }
}
