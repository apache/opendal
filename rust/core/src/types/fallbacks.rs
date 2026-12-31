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

/// Controls which client-side fallbacks an [`Operator`](crate::Operator) installs
/// when the underlying service does not support an operation natively.
///
/// Standard operator constructors enable all fallbacks by default so Rust and
/// language bindings share the same behavior out of the box. Call
/// [`Operator::with_fallbacks`](crate::Operator::with_fallbacks) to disable
/// individual fallbacks or pass [`Fallbacks::none`] to disable all of them.
///
/// Disabling a fallback causes unsupported operations or options to fail fast
/// with [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported) unless the
/// service implements them natively. For [`dir_stat`](Self::dir_stat),
/// disabling the fallback forwards `stat("dir/")` directly to the service,
/// which returns [`ErrorKind::NotFound`](crate::ErrorKind::NotFound) on flat
/// stores without explicit directory markers.
///
/// # Examples
///
/// ```
/// use opendal_core::services::Memory;
/// use opendal_core::{Fallbacks, Operator, Result};
///
/// # fn example() -> Result<()> {
/// let op = Operator::new(Memory::default())?.with_fallbacks(
///     Fallbacks::default()
///         .with_dir_stat(false)
///         .with_glob_list(false),
/// );
/// assert!(!op.info().hints().dir_stat());
/// assert!(!op.info().capability().list_with_glob());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fallbacks {
    dir_stat: bool,
    suffix_read: bool,
    recursive_list: bool,
    glob_list: bool,
    recursive_delete: bool,
}

impl Default for Fallbacks {
    fn default() -> Self {
        Self::all()
    }
}

impl Fallbacks {
    /// Enable all supported client-side fallbacks.
    #[must_use]
    pub const fn all() -> Self {
        Self {
            dir_stat: true,
            suffix_read: true,
            recursive_list: true,
            glob_list: true,
            recursive_delete: true,
        }
    }

    /// Disable all client-side fallbacks.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            dir_stat: false,
            suffix_read: false,
            recursive_list: false,
            glob_list: false,
            recursive_delete: false,
        }
    }

    /// Enable or disable directory stat fallback via a one-entry listing.
    ///
    /// When enabled and the service supports `stat` and `list` with
    /// [`Hints::dir_stat`](crate::Hints::dir_stat) set to `false`, an
    /// unconditional, unversioned `stat("dir/")` checks whether at least one
    /// entry exists under `"dir/"`.
    #[must_use]
    pub const fn with_dir_stat(mut self, enabled: bool) -> Self {
        self.dir_stat = enabled;
        self
    }

    /// Enable or disable suffix range read fallback via `stat` or a content
    /// length hint.
    #[must_use]
    pub const fn with_suffix_read(mut self, enabled: bool) -> Self {
        self.suffix_read = enabled;
        self
    }

    /// Enable or disable recursive list fallback via directory traversal.
    ///
    /// Simulated recursive delete also relies on effective recursive listing,
    /// so disabling this fallback prevents simulated recursive delete on
    /// services without native `list_with_recursive`.
    #[must_use]
    pub const fn with_recursive_list(mut self, enabled: bool) -> Self {
        self.recursive_list = enabled;
        self
    }

    /// Enable or disable client-side glob list fallback.
    ///
    /// Services advertising native [`Capability::list_with_glob`](crate::Capability::list_with_glob)
    /// handle glob patterns directly. Otherwise OpenDAL evaluates
    /// [`options::ListOptions::glob`](crate::options::ListOptions::glob)
    /// client-side by pruning unrelated directories or filtering a listing.
    #[must_use]
    pub const fn with_glob_list(mut self, enabled: bool) -> Self {
        self.glob_list = enabled;
        self
    }

    /// Enable or disable client-side recursive delete fallback.
    ///
    /// Requires effective `list_with_recursive` support (native or fallback).
    /// Simulated recursive delete rejects versioned or conditional
    /// [`options::DeleteOptions`](crate::options::DeleteOptions) with
    /// [`ErrorKind::Unsupported`](crate::ErrorKind::Unsupported).
    #[must_use]
    pub const fn with_recursive_delete(mut self, enabled: bool) -> Self {
        self.recursive_delete = enabled;
        self
    }

    /// Return whether directory stat fallback is enabled.
    pub const fn dir_stat(&self) -> bool {
        self.dir_stat
    }

    /// Return whether suffix range read fallback is enabled.
    pub const fn suffix_read(&self) -> bool {
        self.suffix_read
    }

    /// Return whether recursive list fallback is enabled.
    pub const fn recursive_list(&self) -> bool {
        self.recursive_list
    }

    /// Return whether glob list fallback is enabled.
    pub const fn glob_list(&self) -> bool {
        self.glob_list
    }

    /// Return whether recursive delete fallback is enabled.
    pub const fn recursive_delete(&self) -> bool {
        self.recursive_delete
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallbacks_presets_and_toggles() {
        let all = Fallbacks::all();
        assert_eq!(Fallbacks::default(), all);
        assert!(all.dir_stat());
        assert!(all.suffix_read());
        assert!(all.recursive_list());
        assert!(all.glob_list());
        assert!(all.recursive_delete());

        let none = Fallbacks::none();
        assert!(!none.dir_stat());
        assert!(!none.suffix_read());
        assert!(!none.recursive_list());
        assert!(!none.glob_list());
        assert!(!none.recursive_delete());

        let custom = none
            .with_dir_stat(true)
            .with_suffix_read(true)
            .with_recursive_list(true)
            .with_glob_list(true)
            .with_recursive_delete(true);
        assert_eq!(custom, all);

        let only_glob_off = all.with_glob_list(false);
        assert!(only_glob_off.dir_stat());
        assert!(only_glob_off.suffix_read());
        assert!(only_glob_off.recursive_list());
        assert!(!only_glob_off.glob_list());
        assert!(only_glob_off.recursive_delete());
    }
}
