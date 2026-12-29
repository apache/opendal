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

//! Options for storage operations.
//!
//! Create options with `Default::default()` and assign the public fields you
//! need. These structs are non-exhaustive so new options can be added over time.

use crate::Metadata;
use crate::Timestamp;
use crate::WriteChecksum;
use crate::raw::Duration;
use crate::types::BytesRange;
use std::collections::HashMap;

/// Options for delete operations.
///
/// Each condition checks the file currently stored at the delete path, and
/// every condition must hold for the delete to proceed:
///
/// - A false condition fails the delete with
///   [`crate::ErrorKind::ConditionNotMatch`].
/// - A condition the service does not advertise through its capability fails
///   the delete with [`crate::ErrorKind::Unsupported`]; OpenDAL never
///   silently drops a condition. A service that cannot preserve a
///   combination of conditions also returns `Unsupported`.
/// - A service-side conflict unrelated to these conditions surfaces as
///   [`crate::ErrorKind::Conflict`].
///
/// With valid, supported options, deleting a missing file remains a
/// successful no-op once every condition holds.
///
/// See the [conditional operation specification][crate::docs::specs::conditional_operations]
/// for the complete cross-operation contract.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct DeleteOptions {
    /// Delete the given version of the file instead of the current one.
    ///
    /// This selects which stored version the delete removes; it is not a
    /// condition on the file.
    ///
    /// Check [`crate::Capability::delete_with_version`] before using this
    /// option.
    pub version: Option<String>,
    /// Whether to delete the target recursively.
    ///
    /// The default, `false`, deletes a single object. With `true`, `"a"` removes
    /// the exact entry and the entire `"a/"` tree. Use `"a/"` to preserve a
    /// coexisting file `"a"`. Neither form removes siblings such as `"ab/"`.
    /// Deleting `"/"` recursively clears the root but preserves the root itself.
    /// Clearing the root requires list access.
    /// Root cleanup rejects conditions and version selectors as unsupported.
    ///
    /// With `true`, the operation returns [`crate::ErrorKind::Unsupported`]
    /// when the service does not advertise
    /// [`crate::Capability::delete_with_recursive`].
    pub recursive: bool,
    /// Delete only when the file at the delete path has this exact ETag.
    ///
    /// The condition succeeds when the file exists and its ETag equals this
    /// value. A file with a different ETag, or a missing file, fails the
    /// delete with [`crate::ErrorKind::ConditionNotMatch`]. Only concrete
    /// ETag values are portable; a wildcard such as `"*"` has no portable
    /// meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise [`crate::Capability::delete_with_if_match`].
    pub if_match: Option<String>,
    /// Delete only when the file at the delete path does not have this ETag.
    ///
    /// With a concrete ETag value, the condition succeeds when the file has
    /// a different ETag or does not exist; deleting a missing file is then a
    /// successful no-op. A file whose ETag equals this value fails the
    /// delete with [`crate::ErrorKind::ConditionNotMatch`]. Only concrete
    /// ETag values are portable; a wildcard such as `"*"` has no portable
    /// meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::delete_with_if_none_match`].
    pub if_none_match: Option<String>,
    /// Delete only when the file at the delete path has this exact version.
    ///
    /// The condition succeeds when the file exists and its version equals
    /// this value. A file with a different version, or a missing file, fails
    /// the delete with [`crate::ErrorKind::ConditionNotMatch`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::delete_with_if_version_match`].
    pub if_version_match: Option<String>,
    /// Delete only when the file at the delete path does not have this
    /// version.
    ///
    /// The condition succeeds when the file exists with a different version.
    /// A file whose version equals this value fails the delete with
    /// [`crate::ErrorKind::ConditionNotMatch`]. When no file exists at the
    /// delete path, no portable behavior is defined.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::delete_with_if_version_not_match`].
    pub if_version_not_match: Option<String>,
    /// Delete only when the file at the delete path still has the identity
    /// recorded in this metadata.
    ///
    /// Pass metadata previously returned by OpenDAL for the same path.
    /// OpenDAL derives a version match when the service supports version
    /// conditions and the metadata contains a version. Otherwise it uses a
    /// non-weak ETag if present. A changed or missing file fails the delete
    /// with [`crate::ErrorKind::ConditionNotMatch`], as does combining this
    /// option with a conflicting `if_match` or `if_version_match` value.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not support the derived primitive condition, and
    /// [`crate::ErrorKind::ConfigInvalid`] when the metadata contains neither
    /// a version nor a non-weak ETag.
    pub if_not_changed: Option<Metadata>,
}

/// Options for creating a [`crate::Deleter`].
///
/// # Groups
/// - Execution: `concurrent`.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct DeleterOptions {
    /// Maximum number of in-flight backend tasks.
    ///
    /// Defaults to `0`. Both `0` and `1` run one backend task at a time. Each
    /// task handles an individual deletion or one batch when the service
    /// supports batching. A service can use multiple requests to process a
    /// single task.
    pub concurrent: usize,
}

/// Options for list operations.
///
/// # Groups
/// - Traversal: `recursive`.
/// - Pagination: `limit`, `start_after`.
/// - Versioning: `versions`, `deleted`.
///
/// The operation fails with [`crate::ErrorKind::Unsupported`] when an option
/// requires a capability that the operator lacks.
#[derive(Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct ListOptions {
    /// Maximum results per request (backend hint) to control memory and throttling.
    pub limit: Option<usize>,
    /// Start listing after this key, excluding the key itself.
    ///
    /// List results have no guaranteed order.
    ///
    /// Setting this requires [`Capability::list_with_start_after`](crate::Capability::list_with_start_after).
    pub start_after: Option<String>,
    /// Opaque checkpoint returned by [`crate::Lister::resume_token`].
    ///
    /// Reuse the same service, path and listing options, omitting `start_after`.
    /// Combining both returns [`crate::ErrorKind::ConfigInvalid`]. Requires
    /// [`crate::Capability::list_with_resume_token`]. Unsupported modes such
    /// as simulated glob or recursive traversal return [`crate::ErrorKind::Unsupported`].
    pub resume_token: Option<String>,
    /// Whether to list recursively under the prefix; default `false`.
    ///
    /// Setting this option to `true` requires the operator's effective
    /// [`Capability::list_with_recursive`](crate::Capability::list_with_recursive) capability.
    pub recursive: bool,
    /// Include object versions; default `false`.
    ///
    /// Requires [`Capability::list_with_versions`](crate::Capability::list_with_versions).
    pub versions: bool,
    /// Include delete markers; default `false`.
    ///
    /// Requires [`Capability::list_with_deleted`](crate::Capability::list_with_deleted).
    pub deleted: bool,
    /// Filter entries with a case-sensitive Unix shell style glob pattern.
    ///
    /// The pattern is relative to the listed directory, or to the parent
    /// directory when the list path is a prefix without a trailing slash.
    /// Entries must also satisfy the list prefix. The pattern determines which
    /// depths can match, independently of [`Self::recursive`].
    ///
    /// - `*` matches zero or more characters within one path component.
    /// - `?` matches one Unicode scalar value within one path component.
    /// - `**` matches zero or more path components and must occupy a whole component.
    /// - `{a,b}` matches either alternative within a component.
    /// - `[ab]`, `[a-z]`, and `[!a-z]` match character sets, ranges, and negated sets.
    /// - A backslash escapes the next character within a component.
    /// - A trailing slash restricts matches to directories.
    ///
    /// Requires [`Capability::list_with_glob`](crate::Capability::list_with_glob). Services with native glob
    /// support handle patterns directly; otherwise [`crate::layers::SimulateLayer`]
    /// (installed automatically by the default `auto-simulate` feature) evaluates
    /// patterns client-side. Combining a multi-directory pattern with
    /// `start_after`, `versions`, or `deleted` during client-side simulation
    /// also requires [`Capability::list_with_recursive`](crate::Capability::list_with_recursive).
    /// Empty or malformed patterns fail with [`crate::ErrorKind::ConfigInvalid`].
    ///
    /// OpenDAL can infer parent directories from object keys and track which
    /// implied directories it has already returned within a listing. A new
    /// listing with `start_after` resumes by key alone. To receive each matching
    /// implied directory once, omit the marker and consume the same listing to
    /// the end.
    pub glob: Option<String>,
}

impl std::fmt::Debug for ListOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListOptions")
            .field("limit", &self.limit)
            .field("start_after", &self.start_after)
            .field(
                "resume_token",
                &self.resume_token.as_ref().map(|_| "<redacted>"),
            )
            .field("recursive", &self.recursive)
            .field("versions", &self.versions)
            .field("deleted", &self.deleted)
            .field("glob", &self.glob)
            .finish()
    }
}

/// Options for read operations.
///
/// Each condition checks the file being read, and every condition must hold
/// for the read to proceed. Once the option and capability checks pass, a
/// read that reaches storage fails with [`crate::ErrorKind::NotFound`] for a
/// missing file, no matter which conditions are set. An existing file that
/// fails a condition returns [`crate::ErrorKind::ConditionNotMatch`], and a
/// condition the service does not advertise through its capability returns
/// [`crate::ErrorKind::Unsupported`]; OpenDAL never silently drops a
/// condition. A read with a zero limit or an empty range validates the read
/// options and capabilities, then returns an empty buffer without accessing
/// storage or evaluating conditions against the file.
///
/// See the [conditional operation specification][crate::docs::specs::conditional_operations]
/// for the complete cross-operation contract.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct ReadOptions {
    /// Set `range` for this operation.
    ///
    /// If we have a file with size `n`.
    ///
    /// - `..` means read bytes in range `[0, n)` of file.
    /// - `0..1024` and `..1024` means read bytes in range `[0, 1024)` of file
    /// - `1024..` means read bytes in range `[1024, n)` of file
    /// - `BytesRange::suffix(1024)` means read the last `min(1024, n)` bytes of file
    ///
    /// The type implements `From<RangeBounds<u64>>`, so users can use `(1024..).into()` instead.
    pub range: BytesRange,
    /// Return at most this many bytes from the start of the selected range,
    /// accepting EOF after a valid starting byte.
    ///
    /// A non-zero limit on a forward selection starting at or beyond EOF
    /// returns [`crate::ErrorKind::RangeNotSatisfied`]. A zero limit returns
    /// an empty buffer after option and capability validation, without
    /// accessing storage. Without a limit, bounded forward ranges require the
    /// full requested length.
    ///
    /// Setting a limit with a positive `chunk`, with `concurrent` greater
    /// than one, or when presigning a read returns [`crate::ErrorKind::ConfigInvalid`].
    ///
    /// [`crate::Writer::copy_from_options`] copies at most the same number of
    /// bytes from the start of the selected range.
    pub limit: Option<u64>,
    /// Read the given version of the file instead of the current one.
    ///
    /// This selects which stored version the read returns; it is not a
    /// condition on the file. A version that does not exist returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// Check [`crate::Capability::read_with_version`] before using this
    /// option.
    pub version: Option<String>,

    /// Read only when the file has this exact ETag.
    ///
    /// The condition succeeds when the file exists and its ETag equals this
    /// value. A file with a different ETag returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`]. Only concrete ETag values are
    /// portable; a wildcard such as `"*"` has no portable meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise [`crate::Capability::read_with_if_match`].
    pub if_match: Option<String>,
    /// Read only when the file does not have this ETag.
    ///
    /// With a concrete ETag value, the condition succeeds when the file
    /// exists with a different ETag. A file whose ETag equals this value
    /// returns [`crate::ErrorKind::ConditionNotMatch`]; a missing file
    /// returns [`crate::ErrorKind::NotFound`]. Only concrete ETag values
    /// are portable; a wildcard such as `"*"` has no portable meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_none_match`].
    pub if_none_match: Option<String>,
    /// Read only when the file has this exact version.
    ///
    /// The condition succeeds when the file exists and its version equals
    /// this value. A file with a different version returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_version_match`].
    pub if_version_match: Option<String>,
    /// Read only when the file does not have this version.
    ///
    /// The condition succeeds when the file exists with a different version.
    /// A file whose version equals this value returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_version_not_match`].
    pub if_version_not_match: Option<String>,
    /// Read only when the file was modified after this timestamp.
    ///
    /// The condition succeeds when the file exists and was modified after
    /// this time. A file not modified since this time returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_modified_since`].
    pub if_modified_since: Option<Timestamp>,
    /// Read only when the file was not modified after this timestamp.
    ///
    /// The condition succeeds when the file exists and was not modified
    /// after this time. A file modified after this time returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_unmodified_since`].
    pub if_unmodified_since: Option<Timestamp>,

    /// Known content length of the object.
    ///
    /// This is an execution hint that allows OpenDAL to avoid extra metadata
    /// requests while planning reads. It must not be used as an object identity
    /// or consistency condition.
    pub content_length_hint: Option<u64>,

    /// Set `concurrent` for the operation.
    ///
    /// OpenDAL reads a file without concurrency by default. This is not efficient for cases when users
    /// read large chunks of data. By setting `concurrent` together with `chunk`, opendal will read
    /// files concurrently on supported storage services.
    ///
    /// By setting `concurrent`, opendal will fetch chunks concurrently with
    /// the given chunk size. Without `chunk`, OpenDAL does not read concurrently.
    /// `0` has the same behavior as `1`.
    ///
    /// Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)
    /// for more details.
    pub concurrent: usize,
    /// Set `chunk` for the operation.
    ///
    /// By default, OpenDAL reads the range with a single request instead of in chunks. Users can set chunk
    /// based on their own needs.
    /// `Some(0)` has the same behavior as `None`.
    ///
    /// A chunked open-ended or nonempty suffix read can stat the file to learn
    /// its length. The stat carries the requested version and conditions and
    /// requires their corresponding capabilities. A configured
    /// `content_length_hint` supplies the length directly. If a native suffix
    /// read cannot obtain a length, OpenDAL streams the requested suffix in a
    /// single request.
    ///
    /// Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)
    /// for more details.
    pub chunk: Option<usize>,

    /// Request a `content-type` response header override from services that
    /// support it, including for presigned read requests.
    pub override_content_type: Option<String>,
    /// Request a `cache-control` response header override from services that
    /// support it, including for presigned read requests.
    pub override_cache_control: Option<String>,
    /// Request a `content-disposition` response header override from services
    /// that support it, including for presigned read requests.
    pub override_content_disposition: Option<String>,

    /// Request full-file checksum metadata when the service can provide it.
    ///
    /// This hint defaults to `false`. Services can ignore it or return checksum
    /// metadata by default. It does not require a checksum or verify the read.
    /// Use [`crate::Reader::metadata`] to inspect metadata from a reader.
    ///
    /// See the [checksum specification][crate::docs::specs::checksum].
    pub checksum: bool,
}

/// Options for reader operations.
///
/// Each condition checks the file being read, and every condition must hold
/// for the reader to produce data. Once the option and capability checks
/// pass, a read that reaches storage fails with
/// [`crate::ErrorKind::NotFound`] for a missing file, no matter which
/// conditions are set. An existing file that fails a condition returns
/// [`crate::ErrorKind::ConditionNotMatch`], and a condition the service does
/// not advertise through its capability returns
/// [`crate::ErrorKind::Unsupported`]; OpenDAL never silently drops a
/// condition. Creating the reader checks the options and capabilities
/// without accessing storage.
///
/// See the [conditional operation specification][crate::docs::specs::conditional_operations]
/// for the complete cross-operation contract.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct ReaderOptions {
    /// Read the given version of the file instead of the current one.
    ///
    /// This selects which stored version the reader returns; it is not a
    /// condition on the file. A version that does not exist returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// Check [`crate::Capability::read_with_version`] before using this
    /// option.
    pub version: Option<String>,

    /// Read only when the file has this exact ETag.
    ///
    /// The condition succeeds when the file exists and its ETag equals this
    /// value. A file with a different ETag returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`]. Only concrete ETag values are
    /// portable; a wildcard such as `"*"` has no portable meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise [`crate::Capability::read_with_if_match`].
    pub if_match: Option<String>,
    /// Read only when the file does not have this ETag.
    ///
    /// With a concrete ETag value, the condition succeeds when the file
    /// exists with a different ETag. A file whose ETag equals this value
    /// returns [`crate::ErrorKind::ConditionNotMatch`]; a missing file
    /// returns [`crate::ErrorKind::NotFound`]. Only concrete ETag values
    /// are portable; a wildcard such as `"*"` has no portable meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_none_match`].
    pub if_none_match: Option<String>,
    /// Read only when the file has this exact version.
    ///
    /// The condition succeeds when the file exists and its version equals
    /// this value. A file with a different version returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_version_match`].
    pub if_version_match: Option<String>,
    /// Read only when the file does not have this version.
    ///
    /// The condition succeeds when the file exists with a different version.
    /// A file whose version equals this value returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_version_not_match`].
    pub if_version_not_match: Option<String>,
    /// Read only when the file was modified after this timestamp.
    ///
    /// The condition succeeds when the file exists and was modified after
    /// this time. A file not modified since this time returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_modified_since`].
    pub if_modified_since: Option<Timestamp>,
    /// Read only when the file was not modified after this timestamp.
    ///
    /// The condition succeeds when the file exists and was not modified
    /// after this time. A file modified after this time returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::read_with_if_unmodified_since`].
    pub if_unmodified_since: Option<Timestamp>,

    /// Known content length of the object.
    ///
    /// This is an execution hint that allows OpenDAL to avoid extra metadata
    /// requests while planning reads. It must not be used as an object identity
    /// or consistency condition.
    pub content_length_hint: Option<u64>,

    /// Set `concurrent` for the operation.
    ///
    /// OpenDAL reads a file without concurrency by default. This is not efficient for cases when users
    /// read large chunks of data. By setting `concurrent` together with `chunk`, opendal will read
    /// files concurrently on supported storage services.
    ///
    /// By setting `concurrent`, opendal will fetch chunks concurrently with
    /// the given chunk size. Without `chunk`, only [`crate::Reader::fetch`]
    /// reads concurrently, with one request per merged range.
    /// `0` has the same behavior as `1`.
    ///
    /// Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)
    /// for more details.
    pub concurrent: usize,
    /// Set `chunk` for the operation.
    ///
    /// By default, OpenDAL reads each range with a single request instead of in chunks. Users can set
    /// chunk based on their own needs.
    /// `Some(0)` has the same behavior as `None`.
    ///
    /// Open-ended and suffix ranges have the same length lookup rules as
    /// [`ReadOptions::chunk`]. OpenDAL can also plan these ranges from the
    /// complete length observed by an earlier read from this reader.
    ///
    /// Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)
    /// for more details.
    pub chunk: Option<usize>,
    /// Controls read-ahead during concurrent range reads.
    ///
    /// Up to `prefetch` finished reads can each free a slot for another range
    /// read before OpenDAL collects their results.
    ///
    /// The default, `0`, disables these extra slots. Reads already submitted
    /// under `concurrent` can still finish and wait to be collected.
    ///
    /// Serial reads collect each result before starting the next read. Higher
    /// values can increase memory use.
    pub prefetch: usize,

    /// Request full-file checksum metadata for reads through this reader.
    ///
    /// This hint defaults to `false` and follows the same rules as
    /// [`ReadOptions::checksum`].
    pub checksum: bool,
}

const DEFAULT_FETCH_GAP: usize = 1024 * 1024;

/// Options for multi-range fetches on a [`crate::Reader`].
#[derive(Debug, Clone, Eq, PartialEq)]
#[non_exhaustive]
pub struct FetchOptions {
    /// Maximum number of unrequested bytes between ranges to merge, inclusive.
    ///
    /// Defaults to 1 MiB. Merging nearby ranges can reduce the number of reads
    /// at the cost of transferring and discarding the bytes between them.
    /// Set this to zero to merge only overlapping or adjacent ranges.
    pub gap: usize,
}

impl Default for FetchOptions {
    fn default() -> Self {
        Self {
            gap: DEFAULT_FETCH_GAP,
        }
    }
}

/// Options for stat operations.
///
/// Each condition checks the file being observed, and every condition must
/// hold for the stat to return metadata. With valid, supported options, stat
/// returns [`crate::ErrorKind::NotFound`] for a missing file. An existing
/// file that fails a condition returns
/// [`crate::ErrorKind::ConditionNotMatch`], and a condition the service does
/// not advertise through its capability returns
/// [`crate::ErrorKind::Unsupported`]; OpenDAL never silently drops a
/// condition.
///
/// See the [conditional operation specification][crate::docs::specs::conditional_operations]
/// for the complete cross-operation contract.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct StatOptions {
    /// Stat the given version of the file instead of the current one.
    ///
    /// This selects which stored version the stat describes; it is not a
    /// condition on the file. A version that does not exist returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// Check [`crate::Capability::stat_with_version`] before using this
    /// option.
    pub version: Option<String>,

    /// Stat only when the file has this exact ETag.
    ///
    /// The condition succeeds when the file exists and its ETag equals this
    /// value. A file with a different ETag returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`]. Only concrete ETag values are
    /// portable; a wildcard such as `"*"` has no portable meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise [`crate::Capability::stat_with_if_match`].
    pub if_match: Option<String>,
    /// Stat only when the file does not have this ETag.
    ///
    /// With a concrete ETag value, the condition succeeds when the file
    /// exists with a different ETag. A file whose ETag equals this value
    /// returns [`crate::ErrorKind::ConditionNotMatch`]; a missing file
    /// returns [`crate::ErrorKind::NotFound`]. Only concrete ETag values
    /// are portable; a wildcard such as `"*"` has no portable meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::stat_with_if_none_match`].
    pub if_none_match: Option<String>,
    /// Stat only when the file has this exact version.
    ///
    /// The condition succeeds when the file exists and its version equals
    /// this value. A file with a different version returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::stat_with_if_version_match`].
    pub if_version_match: Option<String>,
    /// Stat only when the file does not have this version.
    ///
    /// The condition succeeds when the file exists with a different version.
    /// A file whose version equals this value returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::stat_with_if_version_not_match`].
    pub if_version_not_match: Option<String>,
    /// Stat only when the file was modified after this timestamp.
    ///
    /// The condition succeeds when the file exists and was modified after
    /// this time. A file not modified since this time returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::stat_with_if_modified_since`].
    pub if_modified_since: Option<Timestamp>,
    /// Stat only when the file was not modified after this timestamp.
    ///
    /// The condition succeeds when the file exists and was not modified
    /// after this time. A file modified after this time returns
    /// [`crate::ErrorKind::ConditionNotMatch`]; a missing file returns
    /// [`crate::ErrorKind::NotFound`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::stat_with_if_unmodified_since`].
    pub if_unmodified_since: Option<Timestamp>,

    /// Request a `content-type` response header override from services that
    /// support it, including for presigned stat requests.
    pub override_content_type: Option<String>,
    /// Request a `cache-control` response header override from services that
    /// support it, including for presigned stat requests.
    pub override_cache_control: Option<String>,
    /// Request a `content-disposition` response header override from services
    /// that support it, including for presigned stat requests.
    pub override_content_disposition: Option<String>,

    /// Request full-file checksum metadata when the service can provide it.
    ///
    /// This hint defaults to `false`. Services can ignore it or return checksum
    /// metadata by default. OpenDAL does not read object data to obtain it.
    ///
    /// See the [checksum specification][crate::docs::specs::checksum].
    pub checksum: bool,
}

/// Options for write operations.
///
/// Each condition checks the file currently stored at the write path, and
/// the service evaluates it atomically with the write's visible commit:
///
/// - A false condition fails the write with
///   [`crate::ErrorKind::ConditionNotMatch`] and leaves the previously
///   visible file unchanged. Creating a writer does not access storage, so
///   depending on the service, a check against the stored file fails while
///   writing or when closing the writer. Combining `if_not_changed` with a
///   conflicting `if_match` or `if_version_match` fails before the writer
///   exists, without accessing storage.
/// - A condition the service does not advertise through its capability fails
///   the write with [`crate::ErrorKind::Unsupported`]; OpenDAL never
///   silently drops a condition. A service that cannot preserve a
///   combination of conditions also returns `Unsupported`.
/// - A service-side conflict unrelated to these conditions surfaces as
///   [`crate::ErrorKind::Conflict`].
///
/// See the [conditional operation specification][crate::docs::specs::conditional_operations]
/// for the complete cross-operation contract.
#[derive(Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct WriteOptions {
    /// Opaque checkpoint from [`crate::Writer::resume_token`]. Keep it private.
    /// Reopen the same path with matching options and seek the source to the
    /// new writer's position. A buffered single-shot write supplies the suffix.
    /// S3 restores the original chunk size when omitted. A conflicting effective
    /// size returns [`crate::ErrorKind::ConfigInvalid`]. Only uploads started
    /// with a nonzero chunk can reuse more than the first S3 part.
    /// Requires [`crate::Capability::write_with_resume_token`]. Missing sessions
    /// return [`crate::ErrorKind::NotFound`]. Append conflicts with this option
    /// ([`crate::ErrorKind::ConfigInvalid`]). Presigning and reader inputs
    /// return [`crate::ErrorKind::Unsupported`].
    pub resume_token: Option<String>,
    /// Sets append mode for this operation.
    ///
    /// ### Capability
    ///
    /// Check [`crate::Capability::write_can_append`] before using this option.
    ///
    /// ### Behavior
    ///
    /// - By default, write operations overwrite existing files
    /// - When append is set to true:
    ///   - New data will be appended to the end of existing file
    ///   - If file doesn't exist, it will be created
    /// - If not supported, will return an error
    ///
    /// This operation allows adding data to existing files instead of overwriting them.
    pub append: bool,

    /// Sets Cache-Control header for this write operation.
    ///
    /// ### Behavior
    ///
    /// - If supported, sets Cache-Control as system metadata on the target file
    /// - The value should follow HTTP Cache-Control header format
    /// - If not supported, the value will be ignored
    ///
    /// This operation allows controlling caching behavior for the written content.
    ///
    /// ### Use Cases
    ///
    /// - Setting browser cache duration
    /// - Configuring CDN behavior
    /// - Optimizing content delivery
    /// - Managing cache invalidation
    ///
    /// ### References
    ///
    /// - [MDN Cache-Control](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Cache-Control)
    /// - [RFC 7234 Section 5.2](https://tools.ietf.org/html/rfc7234#section-5.2)
    pub cache_control: Option<String>,
    /// Sets `Content-Type` header for this write operation.
    ///
    /// ### Behavior
    ///
    /// - If supported, sets Content-Type as system metadata on the target file
    /// - The value should follow MIME type format (e.g. "text/plain", "image/jpeg")
    /// - If not supported, the value will be ignored
    ///
    /// This operation allows specifying the media type of the content being written.
    pub content_type: Option<String>,
    /// Sets Content-Disposition header for this write request.
    ///
    /// ### Behavior
    ///
    /// - If supported, sets Content-Disposition as system metadata on the target file
    /// - The value should follow HTTP Content-Disposition header format
    /// - Common values include:
    ///   - `inline` - Content displayed within browser
    ///   - `attachment` - Content downloaded as file
    ///   - `attachment; filename="example.jpg"` - Downloaded with specified filename
    /// - If not supported, the value will be ignored
    ///
    /// This operation allows controlling how the content should be displayed or downloaded.
    pub content_disposition: Option<String>,
    /// Sets Content-Encoding header for this write request.
    ///
    /// ### Behavior
    ///
    /// - If supported, sets Content-Encoding as system metadata on the target file
    /// - The value should follow HTTP Content-Encoding header format
    /// - Common values include:
    ///   - `gzip` - Content encoded using gzip compression
    ///   - `deflate` - Content encoded using deflate compression
    ///   - `br` - Content encoded using Brotli compression
    ///   - `identity` - No encoding applied (default value)
    /// - If not supported, the value will be ignored
    ///
    /// This operation allows specifying the encoding applied to the content being written.
    pub content_encoding: Option<String>,
    /// Sets Content-Language system metadata on the object being written.
    ///
    /// Use a language tag or a comma-separated list of tags, such as `fr-CA, en`.
    /// A subsequent stat can retrieve the stored value with [`Metadata::content_language`].
    /// Services can ignore this best-effort option.
    pub content_language: Option<String>,
    /// Sets user metadata for this write request.
    ///
    /// ### Capability
    ///
    /// Supplying a map, including an empty one, requires
    /// [`crate::Capability::write_with_user_metadata`]. The write returns
    /// [`crate::ErrorKind::Unsupported`] when the operator lacks this capability.
    ///
    /// Keys and values are strings. Services may limit their sizes or restrict
    /// which characters keys can contain. Some services, such as `s3`, return
    /// keys in lowercase.
    ///
    /// A later stat returns this metadata when the service exposes user metadata.
    /// [`crate::Reader::metadata`] may omit it, for example on `fs`.
    pub user_metadata: Option<HashMap<String, String>>,

    /// Sets how long the new file lives after the write commits.
    ///
    /// A supplied duration overrides the service's default TTL. When unset,
    /// the service uses its usual expiration policy. Services round positive
    /// durations up to their supported precision.
    ///
    /// Returns [`crate::ErrorKind::Unsupported`] when the service does not
    /// advertise [`crate::Capability::write_with_expires`]. With that capability,
    /// a zero duration returns [`crate::ErrorKind::ConfigInvalid`] before the
    /// writer opens. Durations outside the service's supported range return
    /// the same error during the write.
    pub expires: Option<Duration>,
    /// Request native checksum verification for this write.
    ///
    /// [`WriteChecksum::Any`] and [`WriteChecksum::Fast`] allow verification
    /// at the part or block level. [`WriteChecksum::Algo`] and
    /// [`WriteChecksum::Expected`] require full-file verification before
    /// commit. The write result's [`Metadata::checksum`] carries a verified
    /// full-file checksum when the service produces one.
    ///
    /// A writer with a checksum reads every copied range from the source and
    /// uploads it again when using [`crate::Writer::copy_from`]. Each copied
    /// byte costs download and upload bandwidth.
    ///
    /// Returns [`crate::ErrorKind::Unsupported`] before I/O if the service
    /// lacks [`crate::Capability::write_with_checksum`] or cannot fulfill the
    /// requested intent, algorithm, or write mode. Append always rejects
    /// `Algo` and `Expected`. An expected digest of the wrong length returns
    /// [`crate::ErrorKind::ConfigInvalid`].
    ///
    /// A checksum rejection before commit leaves previously committed data
    /// intact, including earlier successful append blocks. A rejected
    /// whole-file creation leaves the key absent. OpenDAL returns
    /// [`crate::ErrorKind::ChecksumMismatch`] for a recognized pre-commit
    /// checksum rejection. If OpenDAL cannot identify the rejection in the
    /// service response, it propagates the service error, which may be
    /// a non-temporary [`crate::ErrorKind::Unexpected`].
    ///
    /// Failure to confirm a required checksum after commit returns a
    /// non-temporary [`crate::ErrorKind::Unexpected`] and new data may already
    /// be visible. `Unexpected` alone leaves the commit status unknown.
    ///
    /// See the [checksum specification][crate::docs::specs::checksum].
    pub checksum: Option<WriteChecksum>,

    /// Write only when the file at the write path has this exact ETag.
    ///
    /// The condition succeeds when the file exists and its ETag equals this
    /// value. A file with a different ETag, or a missing file, fails the
    /// write with [`crate::ErrorKind::ConditionNotMatch`]. Only concrete
    /// ETag values are portable; a wildcard such as `"*"` has no portable
    /// meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise [`crate::Capability::write_with_if_match`].
    pub if_match: Option<String>,
    /// Write only when the file at the write path does not have this ETag.
    ///
    /// With a concrete ETag value, the condition succeeds when the file has
    /// a different ETag or does not exist; the write then replaces or
    /// creates the file. A file whose ETag equals this value fails the write
    /// with [`crate::ErrorKind::ConditionNotMatch`]. Only concrete ETag
    /// values are portable; a wildcard such as `"*"` has no portable meaning
    /// here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::write_with_if_none_match`]. Some services, such
    /// as `s3`, support `if_not_exists` but not `if_none_match`; use
    /// [`WriteOptions::if_not_exists`] when you only need to guard against
    /// an existing file.
    pub if_none_match: Option<String>,
    /// Write only when the file at the write path has this exact version.
    ///
    /// The condition succeeds when the file exists and its version equals
    /// this value. A file with a different version, or a missing file, fails
    /// the write with [`crate::ErrorKind::ConditionNotMatch`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::write_with_if_version_match`].
    pub if_version_match: Option<String>,
    /// Write only when the file at the write path does not have this
    /// version.
    ///
    /// The condition succeeds when the file exists with a different version.
    /// A file whose version equals this value fails the write with
    /// [`crate::ErrorKind::ConditionNotMatch`]. When no file exists at the
    /// write path, no portable behavior is defined.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::write_with_if_version_not_match`].
    pub if_version_not_match: Option<String>,
    /// Write only when no file exists at the write path.
    ///
    /// The condition succeeds when the path is empty, so the write creates
    /// the file. An existing file fails the write with
    /// [`crate::ErrorKind::ConditionNotMatch`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::write_with_if_not_exists`].
    pub if_not_exists: bool,
    /// Write only when the file at the write path still has the identity
    /// recorded in this metadata.
    ///
    /// Pass metadata previously returned by OpenDAL for the same path.
    /// OpenDAL derives a version match when the service supports version
    /// conditions and the metadata contains a version. Otherwise it uses a
    /// non-weak ETag if present. A changed or missing file fails the write
    /// with [`crate::ErrorKind::ConditionNotMatch`], as does combining this
    /// option with a conflicting `if_match` or `if_version_match` value.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not support the derived primitive condition, and
    /// [`crate::ErrorKind::ConfigInvalid`] when the metadata contains neither
    /// a version nor a non-weak ETag.
    pub if_not_changed: Option<Metadata>,

    /// Sets concurrent write operations for this writer.
    ///
    /// ## Behavior
    ///
    /// - By default, OpenDAL writes files sequentially
    /// - `0` has the same behavior as `1`
    /// - When concurrent is greater than `1`:
    ///   - Multiple write operations can execute in parallel
    ///   - Write operations return immediately without waiting if tasks space are available
    ///   - Close operation ensures all writes complete in order
    ///   - Memory usage increases with concurrency level
    /// - If not supported, falls back to sequential writes
    ///
    /// [`crate::Operator::write_with`] and [`crate::Operator::write_options`]
    /// without `chunk` or a checkpoint pass the whole buffer to the service writer as one
    /// write. A service that splits the buffer internally, such as `fs` with
    /// `direct_io` on Linux, can write the parts concurrently.
    ///
    /// This feature significantly improves performance when:
    /// - Writing large files
    /// - Network latency is high
    /// - Storage service supports concurrent uploads like multipart uploads
    ///
    /// ## Performance Impact
    ///
    /// Setting appropriate concurrency can:
    /// - Increase write throughput
    /// - Reduce total write time
    /// - Better utilize available bandwidth
    /// - Trade memory for performance
    pub concurrent: usize,
    /// Sets chunk size for buffered writes.
    ///
    /// ### Capability
    ///
    /// Check [`crate::Capability::write_multi_min_size`] and [`crate::Capability::write_multi_max_size`] for size limits.
    ///
    /// ### Behavior
    ///
    /// - By default, OpenDAL buffers data until it reaches the service's
    ///   [`crate::Capability::write_multi_min_size`] and then writes everything
    ///   buffered at once; a service without that minimum receives each write
    ///   as it arrives
    /// - For fresh writes, `Some(0)` has the same behavior as `None`. On S3
    ///   restart, `None` restores the saved setting and `Some(0)` requests
    ///   variable parts, which conflicts with a fixed-size checkpoint.
    /// - When chunk size is set:
    ///   - Data will be buffered until reaching chunk size
    ///   - Each chunk reaches the service writer as one write; a service may
    ///     add requests, such as the ones that start and complete an S3
    ///     multipart upload
    ///   - Last chunk may be smaller than chunk size
    /// - Important considerations:
    ///   - Some services require minimum chunk sizes, so OpenDAL raises a chunk
    ///     size below [`crate::Capability::write_multi_min_size`] to that minimum
    ///     and lowers one above [`crate::Capability::write_multi_max_size`] to
    ///     that maximum
    ///   - Smaller chunks increase API calls and costs
    ///   - Larger chunks increase memory usage, but improve performance and reduce costs
    ///
    /// ### Performance Impact
    ///
    /// Setting appropriate chunk size can:
    /// - Reduce number of API calls
    /// - Improve overall throughput
    /// - Lower operation costs
    /// - Better utilize network bandwidth
    pub chunk: Option<usize>,
}

impl std::fmt::Debug for WriteOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteOptions")
            .field(
                "resume_token",
                &self.resume_token.as_ref().map(|_| "<redacted>"),
            )
            .field("append", &self.append)
            .field("cache_control", &self.cache_control)
            .field("content_type", &self.content_type)
            .field("content_disposition", &self.content_disposition)
            .field("content_encoding", &self.content_encoding)
            .field("content_language", &self.content_language)
            .field("user_metadata", &self.user_metadata)
            .field("expires", &self.expires)
            .field("checksum", &self.checksum)
            .field("if_match", &self.if_match)
            .field("if_none_match", &self.if_none_match)
            .field("if_version_match", &self.if_version_match)
            .field("if_version_not_match", &self.if_version_not_match)
            .field("if_not_exists", &self.if_not_exists)
            .field("if_not_changed", &self.if_not_changed)
            .field("concurrent", &self.concurrent)
            .field("chunk", &self.chunk)
            .finish()
    }
}

/// Options for one complete source object in a composition.
///
/// These options select or constrain the source object. They do not apply to
/// the destination object.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct ComposeSourceOptions {
    /// Compose this version of the source object.
    ///
    /// This selects which stored version the composition reads; it is not a
    /// condition on the destination object.
    ///
    /// Check [`crate::Capability::compose_with_source_version`] before using
    /// this option.
    pub version: Option<String>,
    /// Compose only when the selected source has this exact ETag.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::compose_with_source_if_match`].
    pub if_match: Option<String>,
    /// Compose only when the selected source retains this metadata identity.
    ///
    /// OpenDAL selects the metadata version when the service supports source
    /// versions. Otherwise it uses a non-weak ETag if present. The operation
    /// returns [`crate::ErrorKind::Unsupported`] when the service does not
    /// support the derived source option, and
    /// [`crate::ErrorKind::ConfigInvalid`] when the metadata contains neither
    /// a version nor a non-weak ETag.
    pub if_not_changed: Option<Metadata>,
}

/// Options for composing complete source objects into one destination object.
///
/// Metadata fields apply only to the destination. Conditions check the
/// destination object and follow the matching [`WriteOptions`] contracts.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct ComposeOptions {
    /// Sets Cache-Control metadata on the destination object.
    pub cache_control: Option<String>,
    /// Sets Content-Type metadata on the destination object.
    pub content_type: Option<String>,
    /// Sets Content-Disposition metadata on the destination object.
    pub content_disposition: Option<String>,
    /// Sets Content-Encoding metadata on the destination object.
    pub content_encoding: Option<String>,
    /// Sets user metadata on the destination object.
    pub user_metadata: Option<HashMap<String, String>>,
    /// Compose only when the destination has this exact ETag.
    pub if_match: Option<String>,
    /// Compose only when the destination does not have this ETag.
    pub if_none_match: Option<String>,
    /// Compose only when the destination has this exact version.
    pub if_version_match: Option<String>,
    /// Compose only when the destination does not have this version.
    pub if_version_not_match: Option<String>,
    /// Compose only when no destination object exists.
    pub if_not_exists: bool,
    /// Compose only when the destination still has this metadata identity.
    ///
    /// OpenDAL derives a version match when the service supports version
    /// conditions and the metadata contains a version. Otherwise it uses a
    /// non-weak ETag if present. The operation returns
    /// [`crate::ErrorKind::Unsupported`] when the service does not support the
    /// derived primitive condition, and [`crate::ErrorKind::ConfigInvalid`]
    /// when the metadata contains neither a version nor a non-weak ETag.
    pub if_not_changed: Option<Metadata>,
    /// Maximum number of independent backend composition tasks.
    ///
    /// The default value is `1`. Services that use one atomic request may
    /// ignore values greater than `1`.
    pub concurrent: usize,
}

/// Options for copy operations.
///
/// Each condition checks the destination file, never the source, and every
/// condition must hold for the copy to proceed:
///
/// - A false condition fails the copy with
///   [`crate::ErrorKind::ConditionNotMatch`].
/// - A condition the service does not advertise through its capability fails
///   the copy with [`crate::ErrorKind::Unsupported`]; OpenDAL never silently
///   drops a condition.
/// - A missing source fails the copy with [`crate::ErrorKind::NotFound`];
///   when a condition error applies at the same time, which error the copy
///   returns is unspecified.
/// - A service-side conflict unrelated to these conditions surfaces as
///   [`crate::ErrorKind::Conflict`].
///
/// See the [conditional operation specification][crate::docs::specs::conditional_operations]
/// for the complete cross-operation contract.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct CopyOptions {
    /// Copy only when no file exists at the destination path.
    ///
    /// The condition succeeds when the destination path is empty, so the
    /// copy creates the destination file. An existing destination file fails
    /// the copy with [`crate::ErrorKind::ConditionNotMatch`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::copy_with_if_not_exists`].
    pub if_not_exists: bool,

    /// Copy only when the destination file has this exact ETag.
    ///
    /// The condition succeeds when the destination file exists and its ETag
    /// equals this value. A destination file with a different ETag, or a
    /// missing destination file, fails the copy with
    /// [`crate::ErrorKind::ConditionNotMatch`]. Only concrete ETag values
    /// are portable; a wildcard such as `"*"` has no portable meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise [`crate::Capability::copy_with_if_match`].
    pub if_match: Option<String>,
    /// Copy only when the destination file does not have this ETag.
    ///
    /// With a concrete ETag value, the condition succeeds when the
    /// destination file has a different ETag or does not exist; the copy
    /// then replaces or creates the destination file. A destination file
    /// whose ETag equals this value fails the copy with
    /// [`crate::ErrorKind::ConditionNotMatch`]. Only concrete ETag values
    /// are portable; a wildcard such as `"*"` has no portable meaning here.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::copy_with_if_none_match`].
    pub if_none_match: Option<String>,
    /// Copy only when the destination file has this exact version.
    ///
    /// The condition succeeds when the destination file exists and its
    /// version equals this value. A destination file with a different
    /// version, or a missing destination file, fails the copy with
    /// [`crate::ErrorKind::ConditionNotMatch`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::copy_with_if_version_match`].
    pub if_version_match: Option<String>,
    /// Copy only when the destination file does not have this version.
    ///
    /// The condition succeeds when the destination file exists with a
    /// different version. A destination file whose version equals this value
    /// fails the copy with [`crate::ErrorKind::ConditionNotMatch`]. When no
    /// destination file exists, no portable behavior is defined.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::copy_with_if_version_not_match`].
    pub if_version_not_match: Option<String>,
    /// Copy only when the destination file still has the identity recorded
    /// in this metadata.
    ///
    /// Pass metadata previously returned by OpenDAL for the destination
    /// path. OpenDAL derives a version match when the service supports version
    /// conditions and the metadata contains a version. Otherwise it uses a
    /// non-weak ETag if present. A changed or missing destination file
    /// fails the copy with [`crate::ErrorKind::ConditionNotMatch`], as does
    /// combining this option with a conflicting `if_match` or
    /// `if_version_match` value.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not support the derived primitive condition, and
    /// [`crate::ErrorKind::ConfigInvalid`] when the metadata contains neither
    /// a version nor a non-weak ETag.
    pub if_not_changed: Option<Metadata>,

    /// Copy from a specific source file version.
    ///
    /// This selects which stored version of the source the copy reads; it is
    /// not a condition on the destination file. Destination behavior follows
    /// normal copy semantics.
    ///
    /// Check [`crate::Capability::copy_with_source_version`] before using
    /// this option.
    pub source_version: Option<String>,

    /// Replace the destination's metadata set. Defaults to `false`.
    ///
    /// When enabled, the copy uses the supplied metadata and resets omitted
    /// fields to service defaults or leaves them unset. Leave all metadata
    /// options unset to clear the copied metadata. Same-path copy is allowed
    /// and keeps the copied version's content.
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when enabled
    /// without [`crate::Capability::copy_with_replace_metadata`]. It returns
    /// [`crate::ErrorKind::ConfigInvalid`] if any metadata option is supplied
    /// while this flag is `false`.
    pub replace_metadata: bool,

    /// Store these entries as the destination's complete user metadata.
    ///
    /// Requires [`Self::replace_metadata`]. The operation returns
    /// [`crate::ErrorKind::Unsupported`] without
    /// [`crate::Capability::copy_with_user_metadata`], even for an empty map.
    pub user_metadata: Option<HashMap<String, String>>,

    /// Request the destination's Content-Type when replacing metadata.
    ///
    /// Requires [`Self::replace_metadata`]. The service applies this field on
    /// a best-effort basis. Stat the destination to verify the stored value.
    pub content_type: Option<String>,

    /// Request the destination's Content-Language when replacing metadata.
    ///
    /// Use a language tag or a comma-separated list of tags, such as `fr-CA, en`.
    /// Requires [`Self::replace_metadata`]. The service applies this field on
    /// a best-effort basis. Stat the destination to verify the stored value.
    pub content_language: Option<String>,

    /// Request the destination's Content-Disposition when replacing metadata.
    ///
    /// Use a value such as `inline` or `attachment; filename="report.pdf"`.
    /// Requires [`Self::replace_metadata`]. The service applies this field on
    /// a best-effort basis. Stat the destination to verify the stored value.
    pub content_disposition: Option<String>,

    /// Request the destination's Content-Encoding when replacing metadata.
    ///
    /// Use a value such as `gzip` or `br`. OpenDAL does not encode the copied
    /// bytes; the value describes the encoding the source content already has.
    /// Requires [`Self::replace_metadata`]. The service applies this field on
    /// a best-effort basis. Stat the destination to verify the stored value.
    pub content_encoding: Option<String>,

    /// Request the destination's Cache-Control when replacing metadata.
    ///
    /// Use a value such as `max-age=3600` or `no-store`.
    /// Requires [`Self::replace_metadata`]. The service applies this field on
    /// a best-effort basis. Stat the destination to verify the stored value.
    pub cache_control: Option<String>,

    /// Asserted complete content length of the source object.
    ///
    /// OpenDAL may trust this value without reading source metadata. It can use
    /// the value to plan copied ranges and to construct the returned metadata.
    /// An incorrect value can therefore cause incomplete copy planning, failed
    /// requests, or incorrect result metadata.
    ///
    /// A service can ignore this value when its copy operation already reports
    /// an authoritative copied size.
    ///
    /// This option does not pin the source object or protect the copy from a
    /// concurrent source change. Set it only when the caller can guarantee that
    /// the value describes the object that the service will copy, for example by
    /// selecting an immutable [`Self::source_version`]. Otherwise omit it if the
    /// source can change.
    pub source_content_length_hint: Option<u64>,

    /// Sets concurrent copy operations for this copier.
    ///
    /// This is a best-effort execution option. Services that cannot split copy
    /// into concurrent server-side tasks can ignore it. `0` has the same
    /// behavior as `1`.
    pub concurrent: usize,

    /// Sets chunk size for segmented copy operations.
    ///
    /// ### Capability
    ///
    /// Check [`crate::Capability::copy_can_multi`],
    /// [`crate::Capability::copy_multi_min_size`] and
    /// [`crate::Capability::copy_multi_max_size`] before using this feature.
    ///
    /// This is a best-effort execution option. Services that support
    /// server-side segmented copy can use it as the target size for each copy
    /// step. Services that cannot split copy operations can ignore it.
    /// `Some(0)` has the same behavior as `None`.
    pub chunk: Option<usize>,
}

/// Options for rename operations.
///
/// The condition checks the destination file, never the source. A missing
/// source fails the rename with [`crate::ErrorKind::NotFound`]; when a
/// condition error applies at the same time, which error the rename returns
/// is unspecified.
///
/// See the [conditional operation specification][crate::docs::specs::conditional_operations]
/// for the complete cross-operation contract.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct RenameOptions {
    /// Rename only when no file exists at the destination path.
    ///
    /// The condition succeeds when the destination path is empty. An
    /// existing destination file fails the rename with
    /// [`crate::ErrorKind::ConditionNotMatch`].
    ///
    /// The operation returns [`crate::ErrorKind::Unsupported`] when the
    /// service does not advertise
    /// [`crate::Capability::rename_with_if_not_exists`].
    pub if_not_exists: bool,
}

/// Options for restore operations.
///
/// The condition checks the file currently stored at the restore path. The
/// selected version remains the source of the restore, and the restore may
/// still fail because that version does not exist.
///
/// See the [conditional operation specification][crate::docs::specs::conditional_operations]
/// for the complete cross-operation contract.
#[derive(Debug, Clone, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct RestoreOptions {
    /// Restore this historical version as the current version.
    ///
    /// This selects which stored version the restore promotes; it is not a
    /// condition on the file at the restore path.
    ///
    /// Check [`crate::Capability::restore_with_version`] before using this
    /// option.
    pub version: Option<String>,

    /// Restore the selected version only when no file currently exists at
    /// the restore path.
    ///
    /// The condition succeeds when the restore path is empty. An existing
    /// file fails the restore with [`crate::ErrorKind::ConditionNotMatch`],
    /// which protects recovery workflows from overwriting a file recreated
    /// after the version to restore was selected.
    ///
    /// This option requires [`RestoreOptions::version`]; setting it without
    /// a version returns [`crate::ErrorKind::ConfigInvalid`]. The operation
    /// returns [`crate::ErrorKind::Unsupported`] when the service does not
    /// advertise [`crate::Capability::restore_with_if_not_exists`].
    pub if_not_exists: bool,
}
