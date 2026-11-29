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

use std::ffi::c_void;
use std::os::raw::c_char;

use ::opendal as core;

use super::*;
use crate::cancel::{block_on_cancellable, CancelTokenInner};

struct DeleterInner {
    handle: tokio::runtime::Handle,
    deleter: Option<core::Deleter>,
}

impl Drop for DeleterInner {
    fn drop(&mut self) {
        if let Some(v) = self.deleter.take() {
            self.handle.block_on(async move { drop(v) });
        }
    }
}

/// \brief opendal_deleter removes many paths from storage.
///
/// Uses batch deletion when the service supports it. Submitting paths can
/// delete them immediately or trigger a batch. Call `opendal_deleter_flush` to
/// wait for any pending deletions to complete.
///
/// The handle stays usable after a flush. On a batch flush failure, pending
/// paths remain queued for another flush.
///
/// Construct a deleter with `opendal_operator_deleter` and release it with
/// `opendal_deleter_free`. Calls using the same handle must not overlap.
///
/// @see opendal_operator_deleter()
/// @see opendal_deleter_delete()
/// @see opendal_deleter_delete_many()
/// @see opendal_deleter_delete_with()
/// @see opendal_deleter_flush()
#[repr(C)]
pub struct opendal_deleter {
    /// The pointer to the internal Rust deleter state.
    /// Only used to check whether the deleter is NULL.
    inner: *mut c_void,
}

impl opendal_deleter {
    fn deref_mut(&mut self) -> &mut DeleterInner {
        // Safety: the inner should never be null once constructed
        // The use-after-free is undefined behavior
        unsafe { &mut *(self.inner as *mut DeleterInner) }
    }
}

impl opendal_deleter {
    pub(crate) fn new(handle: tokio::runtime::Handle, deleter: core::Deleter) -> Self {
        Self {
            inner: Box::into_raw(Box::new(DeleterInner {
                handle,
                deleter: Some(deleter),
            })) as _,
        }
    }

    /// \brief Submit `path` for deletion.
    ///
    /// Call `opendal_deleter_flush` to complete any pending deletions.
    ///
    /// @param path The path to delete
    /// @return NULL on success, or an `opendal_error *` on failure.
    ///
    /// # Safety
    ///
    /// * The memory pointed to by `path` must contain a valid nul terminator at the
    ///   end of the string.
    ///
    /// # Panic
    ///
    /// * If the `path` points to NULL, this function panics
    #[no_mangle]
    pub unsafe extern "C" fn opendal_deleter_delete(
        &mut self,
        path: *const c_char,
    ) -> *mut opendal_error {
        self.opendal_deleter_delete_with_cancel(path, std::ptr::null(), std::ptr::null())
    }

    /// \brief Submit multiple paths for deletion in one call.
    ///
    /// All paths use default options. Use `opendal_deleter_delete_with` for
    /// per-path options. Submission stops at the first error. Earlier paths may
    /// already have been deleted. Call `opendal_deleter_flush` to complete any
    /// pending deletions.
    ///
    /// @param paths The paths to delete
    /// @param paths_len The number of paths in `paths`
    /// @return NULL on success, or an `opendal_error *` on failure.
    ///
    /// # Safety
    ///
    /// * When `paths_len` is greater than zero, `paths` must point to an array of
    ///   `paths_len` pointers.
    /// * Every pointer in `paths` must point to a string with a valid nul
    ///   terminator.
    ///
    /// # Panic
    ///
    /// * If `paths` or any pointer in `paths` is NULL when `paths_len` is greater
    ///   than zero, this function panics.
    #[no_mangle]
    pub unsafe extern "C" fn opendal_deleter_delete_many(
        &mut self,
        paths: *const *const c_char,
        paths_len: usize,
    ) -> *mut opendal_error {
        self.opendal_deleter_delete_many_with_cancel(paths, paths_len, std::ptr::null())
    }

    /// \brief Submit multiple paths for deletion in one call, supporting cancellation via `cancel`.
    ///
    /// Pass NULL for `cancel` to run without cancellation.
    ///
    /// @param paths The paths to delete
    /// @param paths_len The number of paths in `paths`
    /// @param cancel Optional cancel token, or NULL
    /// @return NULL on success, or an `opendal_error *` on cancellation or failure.
    #[no_mangle]
    pub unsafe extern "C" fn opendal_deleter_delete_many_with_cancel(
        &mut self,
        paths: *const *const c_char,
        paths_len: usize,
        cancel: *const opendal_cancel_token,
    ) -> *mut opendal_error {
        let cancel_token = opendal_cancel_token::as_inner(cancel);
        if paths_len == 0 {
            if cancel_token.is_some_and(CancelTokenInner::is_cancelled) {
                return opendal_error::cancelled();
            }
            return std::ptr::null_mut();
        }

        assert!(!paths.is_null());
        let paths = std::slice::from_raw_parts(paths, paths_len)
            .iter()
            .map(|path| {
                assert!(!path.is_null());
                std::ffi::CStr::from_ptr(*path)
                    .to_str()
                    .expect("malformed path")
                    .to_owned()
            })
            .collect::<Vec<_>>();

        let inner = self.deref_mut();
        let deleter = inner.deleter.as_mut().expect("deleter has been dropped");
        match block_on_cancellable(&inner.handle, cancel_token, deleter.delete_iter(paths)) {
            Ok(()) => std::ptr::null_mut(),
            Err(e) => opendal_error::from_cancellable(e),
        }
    }

    /// \brief Submit `path` for deletion with per-path options.
    ///
    /// @param path The path to delete
    /// @param opts The options for this path, or NULL to use defaults
    /// @see opendal_delete_options
    /// @return NULL on success, or an `opendal_error *` on failure.
    ///
    /// # Safety
    ///
    /// * The memory pointed to by `path` must contain a valid nul terminator at the
    ///   end of the string.
    /// * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
    ///   readable, nul-terminated C string until this function returns. A string that is
    ///   not valid UTF-8 makes this function panic. `opendal_delete_options_set_version`
    ///   stores a copy of its string, which meets this.
    ///
    /// # Panic
    ///
    /// * If the `path` points to NULL, this function panics
    #[no_mangle]
    pub unsafe extern "C" fn opendal_deleter_delete_with(
        &mut self,
        path: *const c_char,
        opts: *const opendal_delete_options,
    ) -> *mut opendal_error {
        self.opendal_deleter_delete_with_cancel(path, opts, std::ptr::null())
    }

    /// \brief Submit `path` for deletion with per-path options, supporting cancellation via `cancel`.
    ///
    /// Pass NULL for `opts` to use defaults, and NULL for `cancel` to run without cancellation.
    ///
    /// @param path The path to delete
    /// @param opts The options for this path, or NULL to use defaults
    /// @param cancel Optional cancel token, or NULL
    /// @return NULL on success, or an `opendal_error *` on cancellation or failure.
    ///
    /// # Safety
    ///
    /// * If `opts` is not NULL, each non-NULL string member of `*opts` must point to a
    ///   readable, nul-terminated C string until this function returns. A string that is
    ///   not valid UTF-8 makes this function panic. `opendal_delete_options_set_version`
    ///   stores a copy of its string, which meets this.
    #[no_mangle]
    pub unsafe extern "C" fn opendal_deleter_delete_with_cancel(
        &mut self,
        path: *const c_char,
        opts: *const opendal_delete_options,
        cancel: *const opendal_cancel_token,
    ) -> *mut opendal_error {
        assert!(!path.is_null());
        let path = std::ffi::CStr::from_ptr(path)
            .to_str()
            .expect("malformed path");
        let delete_opts = if opts.is_null() {
            core::options::DeleteOptions::default()
        } else {
            // SAFETY: `opts` is non-null, and the caller of this function passes
            // options whose non-null `version` is a readable, nul-terminated C
            // string, such as the copy that `opendal_delete_options_set_version`
            // makes.
            (*opts).to_core()
        };

        let cancel_token = opendal_cancel_token::as_inner(cancel);
        let inner = self.deref_mut();
        let deleter = inner.deleter.as_mut().expect("deleter has been dropped");
        match block_on_cancellable(
            &inner.handle,
            cancel_token,
            deleter.delete((path.to_string(), delete_opts)),
        ) {
            Ok(()) => std::ptr::null_mut(),
            Err(e) => opendal_error::from_cancellable(e),
        }
    }

    /// \brief Complete pending deletions and keep the deleter usable.
    ///
    /// Call this before freeing the handle to complete the deletions. If a batch
    /// flush fails, pending paths remain queued for a retry.
    ///
    /// @return NULL on success, or an `opendal_error *` on failure.
    #[no_mangle]
    pub unsafe extern "C" fn opendal_deleter_flush(&mut self) -> *mut opendal_error {
        self.opendal_deleter_flush_with_cancel(std::ptr::null())
    }

    /// \brief Complete pending deletions and keep the deleter usable, supporting cancellation via `cancel`.
    ///
    /// Pass NULL for `cancel` to run without cancellation.
    ///
    /// @param cancel Optional cancel token, or NULL
    /// @return NULL on success, or an `opendal_error *` on cancellation or failure.
    #[no_mangle]
    pub unsafe extern "C" fn opendal_deleter_flush_with_cancel(
        &mut self,
        cancel: *const opendal_cancel_token,
    ) -> *mut opendal_error {
        let cancel_token = opendal_cancel_token::as_inner(cancel);
        let inner = self.deref_mut();
        let deleter = inner.deleter.as_mut().expect("deleter has been dropped");
        match block_on_cancellable(&inner.handle, cancel_token, deleter.close()) {
            Ok(()) => std::ptr::null_mut(),
            Err(e) => opendal_error::from_cancellable(e),
        }
    }

    /// \brief Free the heap memory used by the opendal_deleter.
    ///
    /// Freeing a deleter drops the queued paths that were never flushed: call
    /// `opendal_deleter_flush` first unless you mean to discard them.
    #[no_mangle]
    pub unsafe extern "C" fn opendal_deleter_free(ptr: *mut opendal_deleter) {
        unsafe {
            if !ptr.is_null() {
                drop(Box::from_raw((*ptr).inner as *mut DeleterInner));
                drop(Box::from_raw(ptr));
            }
        }
    }
}
