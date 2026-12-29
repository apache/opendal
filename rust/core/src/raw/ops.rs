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

//! Ops provides the operation args struct like [`OpRead`] for user.
//!
//! By using ops, users can add more context for operation.

use crate::BytesRange;
use crate::Timestamp;
use crate::UserMetadata;
use crate::options;
use crate::raw::*;
use crate::types::compact::CompactValues;
use crate::types::metadata::user_metadata_encoded_len;
use crate::types::metadata::write_user_metadata;
use crate::{Capability, Error, ErrorKind, Metadata, Result, WriteChecksum};

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

#[inline]
fn string_value(values: &CompactValues, field: usize) -> Option<&str> {
    values.get_str(field)
}

#[inline]
fn encode_timestamp(value: Timestamp) -> [u8; 12] {
    let mut encoded = [0; 12];
    encoded[..8].copy_from_slice(&value.as_second().to_le_bytes());
    encoded[8..].copy_from_slice(&value.subsec_nanosecond().to_le_bytes());
    encoded
}

#[inline]
fn decode_timestamp(value: &[u8]) -> Timestamp {
    let seconds = i64::from_le_bytes(value[..8].try_into().unwrap());
    let nanoseconds = i32::from_le_bytes(value[8..].try_into().unwrap());
    Timestamp::new(seconds, nanoseconds).expect("operation stores a previously validated timestamp")
}

fn sorted_user_metadata(value: HashMap<String, String>) -> Vec<(String, String)> {
    let mut value: Vec<_> = value.into_iter().collect();
    value.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    value
}

fn new_unsupported_error(op: Operation, args: &str) -> Error {
    let op = op.into_static();

    Error::new(
        ErrorKind::Unsupported,
        format!(
            "The service does not support the operation {op} with the arguments {args}. Please verify if the relevant flags have been enabled, or submit an issue if you believe this is incorrect."
        ),
    )
    .with_operation(op)
}

enum IfNotChangedIdentity<'a> {
    Version(&'a str),
    Etag(&'a str),
}

fn select_if_not_changed_identity(
    metadata: &Metadata,
    supports_version: bool,
) -> Option<IfNotChangedIdentity<'_>> {
    if supports_version && let Some(version) = metadata.version() {
        return Some(IfNotChangedIdentity::Version(version));
    }
    if let Some(etag) = metadata.etag().filter(|etag| !etag.starts_with("W/\"")) {
        return Some(IfNotChangedIdentity::Etag(etag));
    }

    // Leave the fallback version for the operation's capability check.
    metadata.version().map(IfNotChangedIdentity::Version)
}

/// Arguments for `create` operation.
///
/// The path must be normalized.
#[derive(Debug, Clone, Default)]
pub struct OpCreateDir {}

impl OpCreateDir {
    /// Create a new `OpCreateDir`.
    pub fn new() -> Self {
        Self::default()
    }
}

/// Arguments for `delete` operation.
///
/// The path must be normalized.
#[derive(Debug, Clone, Default, Eq, Hash, PartialEq)]
pub struct OpDelete {
    flags: u8,
    values: CompactValues,
}

const OP_DELETE_RECURSIVE: u8 = 1;
const OP_DELETE_DEFER_BATCH_FLUSH: u8 = 2;

#[repr(usize)]
enum DeleteField {
    Version,
    IfMatch,
    IfNoneMatch,
    IfVersionMatch,
    IfVersionNotMatch,
}

impl OpDelete {
    /// Create a new `OpDelete`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Lower `options` against `capability`, validate them, and freeze them into service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if `if_not_changed` has no usable
    /// identity or the encoded options exceed `u16::MAX` bytes. Returns
    /// [`ErrorKind::ConditionNotMatch`] if `if_not_changed` conflicts with an
    /// explicit equality condition, and [`ErrorKind::Unsupported`] if an enabled
    /// correctness-critical delete option is unsupported.
    pub fn from_options(capability: &Capability, options: options::DeleteOptions) -> Result<Self> {
        let args = Self::lower_options(capability, options)?;
        args.check(capability)?;
        Ok(args)
    }

    fn lower_options(capability: &Capability, mut options: options::DeleteOptions) -> Result<Self> {
        if let Some(metadata) = options.if_not_changed.take() {
            let (target, identity, name) = match select_if_not_changed_identity(
                &metadata,
                capability.delete_with_if_version_match(),
            ) {
                Some(IfNotChangedIdentity::Version(version)) => {
                    (&mut options.if_version_match, version, "if_version_match")
                }
                Some(IfNotChangedIdentity::Etag(etag)) => (&mut options.if_match, etag, "if_match"),
                None => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "if_not_changed requires a version or a non-weak ETag",
                    )
                    .with_operation(Operation::Delete));
                }
            };

            if let Some(explicit) = target {
                if explicit != identity {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        format!("if_not_changed conflicts with {name}"),
                    )
                    .with_operation(Operation::Delete));
                }
            } else {
                *target = Some(identity.to_owned());
            }
        }

        let fields = [
            options.version.as_deref().map(str::as_bytes),
            options.if_match.as_deref().map(str::as_bytes),
            options.if_none_match.as_deref().map(str::as_bytes),
            options.if_version_match.as_deref().map(str::as_bytes),
            options.if_version_not_match.as_deref().map(str::as_bytes),
        ];
        Ok(Self {
            flags: if options.recursive {
                OP_DELETE_RECURSIVE
            } else {
                0
            },
            values: CompactValues::try_encode(&fields)
                .map_err(|err| err.with_operation(Operation::Delete))?,
        })
    }

    /// Validate correctness-critical delete arguments against `capability`.
    ///
    /// [`crate::Operator`] and [`crate::Deleter`] call this via
    /// [`Self::from_options`]. Layers that dispatch to a service whose
    /// capability is not reflected in the outer stack (such as routing layers)
    /// and callers driving [`crate::raw::Service`] directly should call this
    /// against the target service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] if any set version, recursive, or
    /// conditional option is not advertised by `capability`.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        if self.version().is_some() && !capability.delete_with_version() {
            return Err(new_unsupported_error(Operation::Delete, "version"));
        }
        if self.recursive() && !capability.delete_with_recursive() {
            return Err(new_unsupported_error(Operation::Delete, "recursive"));
        }
        if self.if_match().is_some() && !capability.delete_with_if_match() {
            return Err(new_unsupported_error(Operation::Delete, "if_match"));
        }
        if self.if_none_match().is_some() && !capability.delete_with_if_none_match() {
            return Err(new_unsupported_error(Operation::Delete, "if_none_match"));
        }
        if self.if_version_match().is_some() && !capability.delete_with_if_version_match() {
            return Err(new_unsupported_error(Operation::Delete, "if_version_match"));
        }
        if self.if_version_not_match().is_some() && !capability.delete_with_if_version_not_match() {
            return Err(new_unsupported_error(
                Operation::Delete,
                "if_version_not_match",
            ));
        }

        Ok(())
    }
}

impl OpDelete {
    /// Return the version of the object to delete.
    #[inline]
    pub fn version(&self) -> Option<&str> {
        string_value(&self.values, DeleteField::Version as usize)
    }

    /// Whether this delete should remove objects recursively.
    #[inline]
    pub fn recursive(&self) -> bool {
        self.flags & OP_DELETE_RECURSIVE != 0
    }

    /// Return the ETag that the object must match before deletion.
    #[inline]
    pub fn if_match(&self) -> Option<&str> {
        string_value(&self.values, DeleteField::IfMatch as usize)
    }

    /// Return the ETag that the object must not match before deletion.
    #[inline]
    pub fn if_none_match(&self) -> Option<&str> {
        string_value(&self.values, DeleteField::IfNoneMatch as usize)
    }

    /// Return the version that the current object must match before deletion.
    #[inline]
    pub fn if_version_match(&self) -> Option<&str> {
        string_value(&self.values, DeleteField::IfVersionMatch as usize)
    }

    /// Return the version that the current object must not match before deletion.
    #[inline]
    pub fn if_version_not_match(&self) -> Option<&str> {
        string_value(&self.values, DeleteField::IfVersionNotMatch as usize)
    }

    /// Returns whether at least one value-bearing conditional option is set.
    #[inline]
    pub fn is_conditional(&self) -> bool {
        self.if_match().is_some()
            || self.if_none_match().is_some()
            || self.if_version_match().is_some()
            || self.if_version_not_match().is_some()
    }

    pub(crate) fn check_root_selectors(&self, path: &str) -> Result<()> {
        if path == "/" && self.recursive() && (self.is_conditional() || self.version().is_some()) {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "clearing the root does not support conditions or version selectors",
            )
            .with_operation(Operation::Delete)
            .with_context("path", path));
        }
        Ok(())
    }

    pub(crate) fn check_root(&self, path: &str, capability: &Capability) -> Result<()> {
        self.check_root_selectors(path)?;
        if path == "/" && self.recursive() && !capability.list() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "clearing the root requires list support",
            )
            .with_operation(Operation::Delete)
            .with_context("path", path));
        }
        Ok(())
    }

    pub(crate) fn defer_batch_flush(&mut self) {
        self.flags |= OP_DELETE_DEFER_BATCH_FLUSH;
    }

    pub(crate) fn take_deferred_batch_flush(&mut self) -> bool {
        let deferred = self.flags & OP_DELETE_DEFER_BATCH_FLUSH != 0;
        self.flags &= !OP_DELETE_DEFER_BATCH_FLUSH;
        deferred
    }

    pub(crate) fn into_non_recursive(mut self) -> Self {
        self.flags &= !OP_DELETE_RECURSIVE;
        self
    }

    #[doc(hidden)]
    pub fn into_version(mut self, version: &str) -> Self {
        self.values = self
            .values
            .replace(DeleteField::Version as usize, version.as_bytes());
        self
    }
}

/// Arguments for `list` operation.
#[derive(Clone, Default)]
pub struct OpList {
    /// The maximum number of results that the service should return per request.
    ///
    /// This can be used to control the memory consumption of a list operation.
    limit: usize,
    fields: ListFields,
}

impl std::fmt::Debug for OpList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpList")
            .field("limit", &self.limit())
            .field("start_after", &self.start_after())
            .field(
                "resume_token",
                &self.resume_token().as_ref().map(|_| "<redacted>"),
            )
            .field("recursive", &self.recursive())
            .field("versions", &self.versions())
            .field("deleted", &self.deleted())
            .field("glob", &self.glob())
            .finish()
    }
}

// A simulated prefix is a path, so it must not consume the compact option budget.
#[derive(Debug, Clone)]
enum ListFields {
    Direct(u8, CompactValues),
    Prefix(u8, std::sync::Arc<(CompactValues, String)>),
}

impl Default for ListFields {
    fn default() -> Self {
        Self::Direct(0, CompactValues::default())
    }
}

const OP_LIST_HAS_LIMIT: u8 = 1;
const OP_LIST_RECURSIVE: u8 = 1 << 1;
const OP_LIST_VERSIONS: u8 = 1 << 2;
const OP_LIST_DELETED: u8 = 1 << 3;

impl OpList {
    fn flags(&self) -> u8 {
        match self.fields {
            ListFields::Direct(flags, _) | ListFields::Prefix(flags, _) => flags,
        }
    }

    fn flags_mut(&mut self) -> &mut u8 {
        match &mut self.fields {
            ListFields::Direct(flags, _) | ListFields::Prefix(flags, _) => flags,
        }
    }

    fn values(&self) -> &CompactValues {
        match &self.fields {
            ListFields::Direct(_, values) => values,
            ListFields::Prefix(_, filter) => &filter.0,
        }
    }

    pub(crate) fn with_prefix(mut self, path: &str) -> Self {
        self.fields = ListFields::Prefix(
            self.flags(),
            std::sync::Arc::new((self.values().clone(), path.to_owned())),
        );
        self
    }

    pub(crate) fn prefix(&self) -> Option<&str> {
        match &self.fields {
            ListFields::Direct(..) => None,
            ListFields::Prefix(_, filter) => Some(&filter.1),
        }
    }

    /// Create a new `OpList`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Validate `options` against `capability` and freeze them into service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if both markers are set or the encoded
    /// options exceed `u16::MAX` bytes, and [`ErrorKind::Unsupported`] when
    /// `capability` does not support an enabled list option.
    pub fn from_options(capability: &Capability, value: options::ListOptions) -> Result<Self> {
        let args =
            Self::encode_options(value).map_err(|err| err.with_operation(Operation::List))?;
        args.check(capability)?;
        Ok(args)
    }

    /// Validate correctness-critical list arguments against `capability`.
    ///
    /// [`crate::Operator`] calls this via [`Self::from_options`]. Layers that
    /// dispatch to a service whose capability is not reflected in the outer
    /// stack (such as routing layers) and callers driving
    /// [`crate::raw::Service`] directly should call this against the target
    /// service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] for conflicting markers, or
    /// [`ErrorKind::Unsupported`] if `resume_token`, `recursive`, `start_after`,
    /// `versions`, `deleted`, or `glob` is set without the matching capability
    /// flag.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        if self.resume_token().is_some() {
            if self.start_after().is_some() {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "start_after and resume_token are mutually exclusive",
                )
                .with_operation(Operation::List));
            }
            if !capability.list_with_resume_token() {
                return Err(new_unsupported_error(Operation::List, "resume_token"));
            }
        }
        if self.recursive() && !capability.list_with_recursive() {
            return Err(new_unsupported_error(Operation::List, "recursive"));
        }
        if self.start_after().is_some() && !capability.list_with_start_after() {
            return Err(new_unsupported_error(Operation::List, "start_after"));
        }
        if self.versions() && !capability.list_with_versions() {
            return Err(new_unsupported_error(Operation::List, "versions"));
        }
        if self.deleted() && !capability.list_with_deleted() {
            return Err(new_unsupported_error(Operation::List, "deleted"));
        }
        if self.glob().is_some() && !capability.list_with_glob() {
            return Err(new_unsupported_error(Operation::List, "glob"));
        }

        Ok(())
    }

    /// Return the maximum number of results per request.
    #[inline]
    pub fn limit(&self) -> Option<usize> {
        (self.flags() & OP_LIST_HAS_LIMIT != 0).then_some(self.limit)
    }

    /// Remove the per-request result limit.
    pub fn without_limit(mut self) -> Self {
        *self.flags_mut() &= !OP_LIST_HAS_LIMIT;
        self.limit = 0;
        self
    }

    /// Return the key after which listing should start.
    #[inline]
    pub fn start_after(&self) -> Option<&str> {
        string_value(self.values(), 0)
    }

    /// Return the opaque checkpoint supplied by the caller.
    pub fn resume_token(&self) -> Option<&str> {
        string_value(self.values(), 2)
    }

    /// Set the glob pattern for this list operation.
    ///
    /// See [`options::ListOptions::glob`] for the pattern contract.
    ///
    /// # Panics
    ///
    /// Panics when the compact value block, including its index, exceeds `u16::MAX` bytes.
    pub fn with_glob(mut self, glob: &str) -> Self {
        self.fields = ListFields::Direct(self.flags(), self.values().replace(1, glob.as_bytes()));
        self
    }

    /// Return the glob pattern for this list operation.
    pub fn glob(&self) -> Option<&str> {
        string_value(self.values(), 1)
    }

    pub(crate) fn clear_glob(&mut self) {
        self.fields = ListFields::Direct(
            self.flags(),
            CompactValues::encode(&[self.values().get(0), None, self.values().get(2)]),
        );
    }

    pub(crate) fn set_recursive(&mut self, recursive: bool) {
        if recursive {
            *self.flags_mut() |= OP_LIST_RECURSIVE;
        } else {
            *self.flags_mut() &= !OP_LIST_RECURSIVE;
        }
    }

    /// Return whether the list operation is recursive.
    #[inline]
    pub fn recursive(&self) -> bool {
        self.flags() & OP_LIST_RECURSIVE != 0
    }

    /// Return whether the operation includes object versions.
    #[inline]
    pub fn versions(&self) -> bool {
        self.flags() & OP_LIST_VERSIONS != 0
    }

    /// Return whether the operation includes deleted objects.
    #[inline]
    pub fn deleted(&self) -> bool {
        self.flags() & OP_LIST_DELETED != 0
    }

    fn encode_options(value: options::ListOptions) -> Result<Self> {
        let mut flags = 0;
        if value.limit.is_some() {
            flags |= OP_LIST_HAS_LIMIT;
        }
        if value.recursive {
            flags |= OP_LIST_RECURSIVE;
        }
        if value.versions {
            flags |= OP_LIST_VERSIONS;
        }
        if value.deleted {
            flags |= OP_LIST_DELETED;
        }
        Ok(Self {
            limit: value.limit.unwrap_or_default(),
            fields: ListFields::Direct(
                flags,
                CompactValues::try_encode(&[
                    value.start_after.as_deref().map(str::as_bytes),
                    value.glob.as_deref().map(str::as_bytes),
                    value.resume_token.as_deref().map(str::as_bytes),
                ])?,
            ),
        })
    }
}

impl From<options::ListOptions> for OpList {
    fn from(value: options::ListOptions) -> Self {
        Self::encode_options(value).expect("list options fit in compact storage")
    }
}

/// Arguments for `presign` operation.
///
/// The path must be normalized. Constructors that accept options return
/// [`ErrorKind::ConfigInvalid`] when the encoded options exceed `u16::MAX` bytes.
#[derive(Debug, Clone)]
pub struct OpPresign {
    expire: Duration,

    op: PresignOperation,
}

impl OpPresign {
    /// Create a new `OpPresign`.
    pub fn new(op: impl Into<PresignOperation>, expire: Duration) -> Self {
        Self {
            op: op.into(),
            expire,
        }
    }

    /// Validate stat options and construct a presigned stat operation.
    pub fn from_stat(
        capability: &Capability,
        options: options::StatOptions,
        expire: Duration,
    ) -> Result<Self> {
        let stat =
            OpStat::encode_options(options).map_err(|err| err.with_operation(Operation::Stat))?;
        let args = Self::new(stat, expire);
        args.check(capability)?;
        Ok(args)
    }

    /// Validate read options and construct a presigned read operation.
    ///
    /// A local read limit cannot be applied to a presigned request.
    pub fn from_read(
        capability: &Capability,
        options: options::ReadOptions,
        expire: Duration,
    ) -> Result<Self> {
        if options.limit.is_some() {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "read limit cannot be used with presigned reads",
            ));
        }
        let (range, read, _) = OpRead::encode_read_options(options)
            .map_err(|err| err.with_operation(Operation::Read))?;
        let args = Self::new(PresignOperation::Read(range, read), expire);
        args.check(capability)?;
        Ok(args)
    }

    /// Lower and validate write options for a presigned write operation.
    pub fn from_write(
        capability: &Capability,
        options: options::WriteOptions,
        expire: Duration,
    ) -> Result<Self> {
        let (write, _) = OpWrite::lower_options(capability, options)?;
        let args = Self::new(write, expire);
        args.check(capability)?;
        Ok(args)
    }

    /// Lower and validate delete options for a presigned delete operation.
    pub fn from_delete(
        capability: &Capability,
        options: options::DeleteOptions,
        expire: Duration,
    ) -> Result<Self> {
        let args = Self::new(OpDelete::lower_options(capability, options)?, expire);
        args.check(capability)?;
        Ok(args)
    }

    /// Return the operation to presign.
    pub fn operation(&self) -> &PresignOperation {
        &self.op
    }

    /// Return the request expiration duration.
    pub fn expire(&self) -> Duration {
        self.expire
    }

    /// Consume OpPresign into (Duration, PresignOperation)
    pub fn into_parts(self) -> (Duration, PresignOperation) {
        (self.expire, self.op)
    }

    /// Validate a presigned operation against the executing stack's capabilities.
    ///
    /// Presigning requires its operation-specific `presign_*` capability.
    /// Shared conditions and contract options keep their corresponding checks.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] for an unsupported presigned operation
    /// or option. Presigned requests cannot append, resume uploads, set write
    /// expiration, or delete recursively. A presigned suffix read requires native support.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        let supported = match self.operation() {
            PresignOperation::Stat(_) => capability.presign_stat(),
            PresignOperation::Read(..) => capability.presign_read(),
            PresignOperation::Write(_) => capability.presign_write(),
            PresignOperation::Delete(_) => capability.presign_delete(),
        };
        if !supported {
            return Err(new_unsupported_error(Operation::Presign, ""));
        }

        match self.operation() {
            PresignOperation::Stat(args) => args.check(capability),
            PresignOperation::Read(range, args) => {
                if range.is_suffix() && !capability.read_with_suffix() {
                    return Err(new_unsupported_error(Operation::Presign, "suffix range"));
                }
                args.check(capability)
            }
            PresignOperation::Write(args) => {
                if args.resume_token().is_some() {
                    return Err(new_unsupported_error(Operation::Presign, "resume_token"));
                }
                if args.append() {
                    return Err(new_unsupported_error(Operation::Presign, "append"));
                }
                if args.expires().is_some() {
                    return Err(new_unsupported_error(Operation::Presign, "expires"));
                }
                args.check(capability)
            }
            PresignOperation::Delete(args) => {
                if args.recursive() {
                    return Err(new_unsupported_error(Operation::Presign, "recursive"));
                }
                args.check(capability)
            }
        }
    }
}

/// Presign operation used for presign.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum PresignOperation {
    /// Presign a stat(head) operation.
    Stat(OpStat),
    /// Presign a read operation.
    Read(BytesRange, OpRead),
    /// Presign a write operation.
    Write(OpWrite),
    /// Presign a delete operation.
    Delete(OpDelete),
}

impl From<OpStat> for PresignOperation {
    fn from(op: OpStat) -> Self {
        Self::Stat(op)
    }
}

impl From<OpRead> for PresignOperation {
    fn from(v: OpRead) -> Self {
        Self::Read(BytesRange::default(), v)
    }
}

impl From<OpWrite> for PresignOperation {
    fn from(v: OpWrite) -> Self {
        Self::Write(v)
    }
}

impl From<OpDelete> for PresignOperation {
    fn from(v: OpDelete) -> Self {
        Self::Delete(v)
    }
}

const READ_CHECKSUM_ZERO_OFFSET: u16 = 1;
const READ_CHECKSUM_REQUIRE_ZERO_OFFSET: u16 = 2;
const READ_CHECKSUM_EXPLICIT: u16 = 3;

/// Arguments for `read` operation.
#[derive(Debug, Clone, Default)]
pub struct OpRead {
    values: CompactValues,
}

#[repr(usize)]
enum ReadField {
    IfMatch,
    IfNoneMatch,
    IfVersionMatch,
    IfVersionNotMatch,
    IfModifiedSince,
    IfUnmodifiedSince,
    OverrideContentType,
    OverrideCacheControl,
    OverrideContentDisposition,
    Version,
    ContentLengthHint,
    StatChecksum,
    SuffixLengthLookup,
}

impl OpRead {
    /// Create a default `OpRead` which will read whole content of path.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return whether both argument sets apply the same source conditions.
    pub(crate) fn same_read(&self, other: &Self) -> bool {
        self.values == other.values
    }

    /// Validate read `options` against `capability` and freeze them into
    /// service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] when the encoded options exceed
    /// `u16::MAX` bytes, and [`ErrorKind::Unsupported`] when `capability` does
    /// not support an enabled version or conditional read option.
    pub fn from_options(
        capability: &Capability,
        options: options::ReadOptions,
    ) -> Result<(BytesRange, Self, OpReader)> {
        let (range, args, reader) = Self::encode_read_options(options)
            .map_err(|err| err.with_operation(Operation::Read))?;
        args.check(capability)?;
        Ok((range, args, reader))
    }

    /// Validate reader `options` against `capability` and freeze them into
    /// service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] when the encoded options exceed
    /// `u16::MAX` bytes, and [`ErrorKind::Unsupported`] when `capability` does
    /// not support an enabled version or conditional read option.
    pub fn from_reader_options(
        capability: &Capability,
        options: options::ReaderOptions,
    ) -> Result<(Self, OpReader)> {
        let (args, reader) = Self::encode_reader_options(options)
            .map_err(|err| err.with_operation(Operation::Read))?;
        args.check(capability)?;
        Ok((args, reader))
    }

    /// Validate correctness-critical read arguments against `capability`.
    ///
    /// [`crate::Operator`] and [`crate::Writer::copy_from_options`] call this
    /// via [`Self::from_options`] and [`Self::from_reader_options`]. Layers
    /// that dispatch to a service whose capability is not reflected in the
    /// outer stack (such as routing layers) and callers driving
    /// [`crate::raw::Service`] directly should call this against the target
    /// service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] if any set version or conditional
    /// option is not advertised by `capability`.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        if !capability.read_with_version() && self.version().is_some() {
            return Err(new_unsupported_error(Operation::Read, "version"));
        }
        if !capability.read_with_if_match() && self.if_match().is_some() {
            return Err(new_unsupported_error(Operation::Read, "if_match"));
        }
        if !capability.read_with_if_none_match() && self.if_none_match().is_some() {
            return Err(new_unsupported_error(Operation::Read, "if_none_match"));
        }
        if !capability.read_with_if_version_match() && self.if_version_match().is_some() {
            return Err(new_unsupported_error(Operation::Read, "if_version_match"));
        }
        if !capability.read_with_if_version_not_match() && self.if_version_not_match().is_some() {
            return Err(new_unsupported_error(
                Operation::Read,
                "if_version_not_match",
            ));
        }
        if !capability.read_with_if_modified_since() && self.if_modified_since().is_some() {
            return Err(new_unsupported_error(Operation::Read, "if_modified_since"));
        }
        if !capability.read_with_if_unmodified_since() && self.if_unmodified_since().is_some() {
            return Err(new_unsupported_error(
                Operation::Read,
                "if_unmodified_since",
            ));
        }

        Ok(())
    }

    /// Validate suffix range support before dispatching a read or a length lookup.
    /// A content length hint lets OpenDAL resolve a suffix into a forward range.
    pub fn check_range(&self, capability: &Capability, range: BytesRange) -> Result<()> {
        if matches!(range, BytesRange::Suffix { size } if size > 0)
            && self.content_length_hint().is_none()
            && !capability.read_with_suffix()
        {
            return Err(new_unsupported_error(Operation::Read, "suffix range"));
        }
        Ok(())
    }

    /// Resolve a suffix using the caller's length hint, when one was supplied.
    pub fn resolve_range_with_hint(&self, range: BytesRange) -> BytesRange {
        match (range, self.content_length_hint()) {
            (BytesRange::Suffix { size }, Some(length)) => {
                let start = length.saturating_sub(size);
                BytesRange::new(start, Some(length - start))
            }
            _ => range,
        }
    }

    /// Validate compose source read arguments against `capability`.
    ///
    /// [`crate::Composer`] calls this via
    /// [`Self::from_compose_source_options`]. Callers driving
    /// [`crate::raw::oio::Compose`] directly should call this against the
    /// target service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] if any set source version or
    /// condition option is not supported for composition by `capability`.
    pub fn check_compose_source(&self, capability: &Capability) -> Result<()> {
        if self.version().is_some() && !capability.compose_with_source_version() {
            return Err(new_unsupported_error(Operation::Compose, "source_version"));
        }
        if self.if_match().is_some() && !capability.compose_with_source_if_match() {
            return Err(new_unsupported_error(Operation::Compose, "source_if_match"));
        }
        if self.if_none_match().is_some() || self.if_version_not_match().is_some() {
            return Err(new_unsupported_error(Operation::Compose, "source_identity"));
        }

        Ok(())
    }

    /// Lower compose source `options` against `capability`, validate them, and
    /// freeze them into service-ready read arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if `if_not_changed` has no usable
    /// identity or the encoded options exceed `u16::MAX` bytes. Returns
    /// [`ErrorKind::ConditionNotMatch`] if `if_not_changed` conflicts with an
    /// explicit source equality condition, and [`ErrorKind::Unsupported`] if a
    /// resulting source option is unsupported.
    pub fn from_compose_source_options(
        capability: &Capability,
        mut options: options::ComposeSourceOptions,
    ) -> Result<Self> {
        if let Some(metadata) = options.if_not_changed.take() {
            let (target, identity, name) = match select_if_not_changed_identity(
                &metadata,
                capability.compose_with_source_version(),
            ) {
                Some(IfNotChangedIdentity::Version(version)) => {
                    (&mut options.version, version, "source version")
                }
                Some(IfNotChangedIdentity::Etag(etag)) => {
                    (&mut options.if_match, etag, "source if_match")
                }
                None => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "if_not_changed requires a version or a non-weak ETag",
                    )
                    .with_operation(Operation::Compose));
                }
            };

            if let Some(explicit) = target {
                if explicit != identity {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        format!("if_not_changed conflicts with {name}"),
                    )
                    .with_operation(Operation::Compose));
                }
            } else {
                *target = Some(identity.to_owned());
            }
        }

        let args = Self::encode_read_values(options::ReadOptions {
            version: options.version,
            if_match: options.if_match,
            ..Default::default()
        })
        .map_err(|err| err.with_operation(Operation::Compose))?;
        args.check_compose_source(capability)?;
        Ok(args)
    }

    /// Returns the content-disposition header that should be sent back by the remote read
    /// operation.
    #[inline]
    pub fn override_content_disposition(&self) -> Option<&str> {
        string_value(&self.values, ReadField::OverrideContentDisposition as usize)
    }

    /// Returns the cache-control header that should be sent back by the remote read operation.
    #[inline]
    pub fn override_cache_control(&self) -> Option<&str> {
        string_value(&self.values, ReadField::OverrideCacheControl as usize)
    }

    /// Returns the content-type header that should be sent back by the remote read operation.
    #[inline]
    pub fn override_content_type(&self) -> Option<&str> {
        string_value(&self.values, ReadField::OverrideContentType as usize)
    }

    /// Get If-Match from option
    #[inline]
    pub fn if_match(&self) -> Option<&str> {
        string_value(&self.values, ReadField::IfMatch as usize)
    }

    /// Get If-None-Match from option
    #[inline]
    pub fn if_none_match(&self) -> Option<&str> {
        string_value(&self.values, ReadField::IfNoneMatch as usize)
    }

    /// Get the version match condition.
    #[inline]
    pub fn if_version_match(&self) -> Option<&str> {
        string_value(&self.values, ReadField::IfVersionMatch as usize)
    }

    /// Get the version non-match condition.
    #[inline]
    pub fn if_version_not_match(&self) -> Option<&str> {
        string_value(&self.values, ReadField::IfVersionNotMatch as usize)
    }

    /// Return the If-Modified-Since condition.
    #[inline]
    pub fn if_modified_since(&self) -> Option<Timestamp> {
        self.values
            .get(ReadField::IfModifiedSince as usize)
            .map(decode_timestamp)
    }

    /// Get If-Unmodified-Since from option
    #[inline]
    pub fn if_unmodified_since(&self) -> Option<Timestamp> {
        self.values
            .get(ReadField::IfUnmodifiedSince as usize)
            .map(decode_timestamp)
    }

    /// Returns whether at least one value-bearing conditional option is set.
    #[inline]
    pub fn is_conditional(&self) -> bool {
        self.if_match().is_some()
            || self.if_none_match().is_some()
            || self.if_version_match().is_some()
            || self.if_version_not_match().is_some()
            || self.if_modified_since().is_some()
            || self.if_unmodified_since().is_some()
    }

    /// Get version from option
    #[inline]
    pub fn version(&self) -> Option<&str> {
        string_value(&self.values, ReadField::Version as usize)
    }

    /// Return whether the caller requested full-file checksum metadata.
    pub fn checksum(&self) -> bool {
        self.values.flags() == READ_CHECKSUM_EXPLICIT
    }

    /// Return whether to request full-file checksum metadata for this range.
    ///
    /// Services that can supply stored checksums use this method
    /// when opening each range, including when resuming a read.
    pub fn checksum_for_range(&self, range: BytesRange) -> bool {
        match self.values.flags() {
            READ_CHECKSUM_EXPLICIT => true,
            READ_CHECKSUM_ZERO_OFFSET | READ_CHECKSUM_REQUIRE_ZERO_OFFSET => {
                matches!(range, BytesRange::Range { offset: 0, size } if size != Some(0))
            }
            _ => false,
        }
    }

    /// Set or clear the hint to request full-file checksum metadata.
    pub fn with_checksum(mut self, checksum: bool) -> Self {
        self.values = self
            .values
            .with_flags(if checksum { READ_CHECKSUM_EXPLICIT } else { 0 });
        self
    }

    /// Request full-file checksum metadata on nonempty forward reads at offset zero.
    /// An existing caller hint keeps its original scope.
    pub fn with_checksum_for_zero_offset(mut self) -> Self {
        if self.values.flags() == 0 {
            self.values = self.values.with_flags(READ_CHECKSUM_ZERO_OFFSET);
        }
        self
    }

    /// Request a checksum at offset zero for a layer that requires verification.
    /// An existing caller hint keeps its range scope.
    pub fn with_required_checksum_for_zero_offset(mut self) -> Self {
        if !self.checksum() {
            self.values = self.values.with_flags(READ_CHECKSUM_REQUIRE_ZERO_OFFSET);
        }
        self
    }

    /// Return whether a verifying layer requires a digest on whole-object reads.
    pub fn requires_checksum_for_zero_offset(&self) -> bool {
        self.values.flags() == READ_CHECKSUM_REQUIRE_ZERO_OFFSET
    }

    pub(crate) fn content_length_hint(&self) -> Option<u64> {
        self.values
            .get(ReadField::ContentLengthHint as usize)
            .map(|value| u64::from_le_bytes(value.try_into().unwrap()))
    }

    fn encode_read_options(value: options::ReadOptions) -> Result<(BytesRange, Self, OpReader)> {
        let range = value.range;
        let reader = OpReader {
            concurrent: value.concurrent.max(1),
            chunk: value.chunk.filter(|&chunk| chunk != 0),
            prefetch: 0,
        };
        Ok((range, Self::encode_read_values(value)?, reader))
    }

    fn encode_reader_options(value: options::ReaderOptions) -> Result<(Self, OpReader)> {
        let reader = OpReader {
            concurrent: value.concurrent.max(1),
            chunk: value.chunk.filter(|&chunk| chunk != 0),
            prefetch: value.prefetch,
        };
        let read = options::ReadOptions {
            version: value.version,
            if_match: value.if_match,
            if_none_match: value.if_none_match,
            if_version_match: value.if_version_match,
            if_version_not_match: value.if_version_not_match,
            if_modified_since: value.if_modified_since,
            if_unmodified_since: value.if_unmodified_since,
            content_length_hint: value.content_length_hint,
            checksum: value.checksum,
            ..Default::default()
        };
        Ok((Self::encode_read_values(read)?, reader))
    }

    fn encode_read_values(value: options::ReadOptions) -> Result<Self> {
        let if_modified_since = value.if_modified_since.map(encode_timestamp);
        let if_unmodified_since = value.if_unmodified_since.map(encode_timestamp);
        let content_length_hint = value.content_length_hint.map(u64::to_le_bytes);
        Ok(Self {
            values: CompactValues::try_encode(&[
                value.if_match.as_deref().map(str::as_bytes),
                value.if_none_match.as_deref().map(str::as_bytes),
                value.if_version_match.as_deref().map(str::as_bytes),
                value.if_version_not_match.as_deref().map(str::as_bytes),
                if_modified_since.as_ref().map(|value| value.as_slice()),
                if_unmodified_since.as_ref().map(|value| value.as_slice()),
                value.override_content_type.as_deref().map(str::as_bytes),
                value.override_cache_control.as_deref().map(str::as_bytes),
                value
                    .override_content_disposition
                    .as_deref()
                    .map(str::as_bytes),
                value.version.as_deref().map(str::as_bytes),
                content_length_hint.as_ref().map(|value| value.as_slice()),
            ])?,
        }
        .with_checksum(value.checksum))
    }
}

/// Arguments for reader operation.
#[derive(Debug, Clone)]
pub struct OpReader {
    /// The number of concurrent requests that reader can send.
    concurrent: usize,
    /// Request chunk size.
    chunk: Option<usize>,
    /// The maximum number of buffers that can be prefetched.
    prefetch: usize,
}

impl Default for OpReader {
    fn default() -> Self {
        Self {
            concurrent: 1,
            chunk: None,
            prefetch: 0,
        }
    }
}

impl OpReader {
    /// Create a new `OpReader`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the number of concurrent requests the reader can send.
    pub fn with_concurrent(mut self, concurrent: usize) -> Self {
        self.concurrent = concurrent.max(1);
        self
    }

    /// Return the number of concurrent requests.
    pub fn concurrent(&self) -> usize {
        self.concurrent
    }

    /// Set the request chunk size. A value of `0` clears the chunk size.
    pub fn with_chunk(mut self, chunk: usize) -> Self {
        self.chunk = (chunk != 0).then_some(chunk);
        self
    }

    /// Return the request chunk size.
    pub fn chunk(&self) -> Option<usize> {
        self.chunk
    }

    /// Set the number of prefetch requests.
    pub fn with_prefetch(mut self, prefetch: usize) -> Self {
        self.prefetch = prefetch;
        self
    }

    /// Return the number of prefetch requests.
    pub fn prefetch(&self) -> usize {
        self.prefetch
    }
}

impl From<options::ReadOptions> for (BytesRange, OpRead, OpReader) {
    fn from(value: options::ReadOptions) -> Self {
        OpRead::encode_read_options(value).expect("read options fit in compact storage")
    }
}

impl From<options::ReaderOptions> for (OpRead, OpReader) {
    fn from(value: options::ReaderOptions) -> Self {
        OpRead::encode_reader_options(value).expect("reader options fit in compact storage")
    }
}

/// Arguments for `stat` operation.
#[derive(Debug, Clone, Default)]
pub struct OpStat {
    values: CompactValues,
}

impl OpStat {
    /// Create a new `OpStat`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Get If-Match from option
    #[inline]
    pub fn if_match(&self) -> Option<&str> {
        string_value(&self.values, ReadField::IfMatch as usize)
    }

    /// Get If-None-Match from option
    #[inline]
    pub fn if_none_match(&self) -> Option<&str> {
        string_value(&self.values, ReadField::IfNoneMatch as usize)
    }

    /// Get the version match condition.
    #[inline]
    pub fn if_version_match(&self) -> Option<&str> {
        string_value(&self.values, ReadField::IfVersionMatch as usize)
    }

    /// Get the version non-match condition.
    #[inline]
    pub fn if_version_not_match(&self) -> Option<&str> {
        string_value(&self.values, ReadField::IfVersionNotMatch as usize)
    }

    /// Get If-Modified-Since from option
    #[inline]
    pub fn if_modified_since(&self) -> Option<Timestamp> {
        self.values
            .get(ReadField::IfModifiedSince as usize)
            .map(decode_timestamp)
    }

    /// Get If-Unmodified-Since from option
    #[inline]
    pub fn if_unmodified_since(&self) -> Option<Timestamp> {
        self.values
            .get(ReadField::IfUnmodifiedSince as usize)
            .map(decode_timestamp)
    }

    /// Returns whether at least one value-bearing conditional option is set.
    #[inline]
    pub fn is_conditional(&self) -> bool {
        self.if_match().is_some()
            || self.if_none_match().is_some()
            || self.if_version_match().is_some()
            || self.if_version_not_match().is_some()
            || self.if_modified_since().is_some()
            || self.if_unmodified_since().is_some()
    }

    /// Returns the content-disposition header that should be sent back by the remote read
    /// operation.
    #[inline]
    pub fn override_content_disposition(&self) -> Option<&str> {
        string_value(&self.values, ReadField::OverrideContentDisposition as usize)
    }

    /// Returns the cache-control header that should be sent back by the remote read operation.
    #[inline]
    pub fn override_cache_control(&self) -> Option<&str> {
        string_value(&self.values, ReadField::OverrideCacheControl as usize)
    }

    /// Returns the content-type header that should be sent back by the remote read operation.
    #[inline]
    pub fn override_content_type(&self) -> Option<&str> {
        string_value(&self.values, ReadField::OverrideContentType as usize)
    }

    /// Get version from option
    #[inline]
    pub fn version(&self) -> Option<&str> {
        string_value(&self.values, ReadField::Version as usize)
    }

    /// Return whether to request full-file checksum metadata.
    pub fn checksum(&self) -> bool {
        self.values.flags() == READ_CHECKSUM_EXPLICIT
            || self.values.get(ReadField::StatChecksum as usize).is_some()
    }

    pub(crate) fn from_read(value: &OpRead) -> Self {
        // `OpStat` shares the `ReadField` layout and ignores content-length
        // hints and range-scoped checksum requests.
        Self {
            values: value.values.clone(),
        }
    }

    pub(crate) fn for_suffix_length(value: &OpRead) -> Option<Self> {
        // Routing layers distinguish a suffix length lookup from a user stat.
        value.values.can_add_field(0).then(|| Self {
            values: value
                .values
                .replace(ReadField::SuffixLengthLookup as usize, b""),
        })
    }

    /// Return whether this stat is a length lookup for a suffix read.
    pub fn is_suffix_length_lookup(&self) -> bool {
        self.values
            .get(ReadField::SuffixLengthLookup as usize)
            .is_some()
    }

    /// Validate stat `options` against `capability` and freeze them into
    /// service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] when the encoded options exceed
    /// `u16::MAX` bytes, and [`ErrorKind::Unsupported`] when `capability` does
    /// not support an enabled version or conditional stat option.
    pub fn from_options(capability: &Capability, options: options::StatOptions) -> Result<Self> {
        let args =
            Self::encode_options(options).map_err(|err| err.with_operation(Operation::Stat))?;
        args.check(capability)?;
        Ok(args)
    }

    /// Validate correctness-critical stat arguments against `capability`.
    ///
    /// [`crate::Operator`] calls this via [`Self::from_options`]. Layers that
    /// dispatch to a service whose capability is not reflected in the outer
    /// stack (such as routing layers) and callers driving
    /// [`crate::raw::Service`] directly should call this against the target
    /// service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] if any set version or conditional
    /// option is not advertised by `capability`.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        if self.is_suffix_length_lookup() {
            if !capability.read_with_suffix() {
                return Err(new_unsupported_error(Operation::Read, "suffix range"));
            }
            if !capability.stat() {
                return Err(new_unsupported_error(Operation::Stat, ""));
            }
        }
        if !capability.stat_with_version() && self.version().is_some() {
            return Err(new_unsupported_error(Operation::Stat, "version"));
        }
        if !capability.stat_with_if_match() && self.if_match().is_some() {
            return Err(new_unsupported_error(Operation::Stat, "if_match"));
        }
        if !capability.stat_with_if_none_match() && self.if_none_match().is_some() {
            return Err(new_unsupported_error(Operation::Stat, "if_none_match"));
        }
        if !capability.stat_with_if_version_match() && self.if_version_match().is_some() {
            return Err(new_unsupported_error(Operation::Stat, "if_version_match"));
        }
        if !capability.stat_with_if_version_not_match() && self.if_version_not_match().is_some() {
            return Err(new_unsupported_error(
                Operation::Stat,
                "if_version_not_match",
            ));
        }
        if !capability.stat_with_if_modified_since() && self.if_modified_since().is_some() {
            return Err(new_unsupported_error(Operation::Stat, "if_modified_since"));
        }
        if !capability.stat_with_if_unmodified_since() && self.if_unmodified_since().is_some() {
            return Err(new_unsupported_error(
                Operation::Stat,
                "if_unmodified_since",
            ));
        }

        Ok(())
    }

    fn encode_options(value: options::StatOptions) -> Result<Self> {
        let if_modified_since = value.if_modified_since.map(encode_timestamp);
        let if_unmodified_since = value.if_unmodified_since.map(encode_timestamp);
        Ok(Self {
            values: CompactValues::try_encode(&[
                value.if_match.as_deref().map(str::as_bytes),
                value.if_none_match.as_deref().map(str::as_bytes),
                value.if_version_match.as_deref().map(str::as_bytes),
                value.if_version_not_match.as_deref().map(str::as_bytes),
                if_modified_since.as_ref().map(|value| value.as_slice()),
                if_unmodified_since.as_ref().map(|value| value.as_slice()),
                value.override_content_type.as_deref().map(str::as_bytes),
                value.override_cache_control.as_deref().map(str::as_bytes),
                value
                    .override_content_disposition
                    .as_deref()
                    .map(str::as_bytes),
                value.version.as_deref().map(str::as_bytes),
                None, // ContentLengthHint is read-only.
                value.checksum.then_some(b""),
            ])?,
        })
    }
}

impl From<options::StatOptions> for OpStat {
    fn from(value: options::StatOptions) -> Self {
        Self::encode_options(value).expect("stat options fit in compact storage")
    }
}

/// Arguments for `write` operation.
#[derive(Clone, Default)]
pub struct OpWrite {
    concurrent: usize,
    plan: Option<Arc<WritePlan>>,
    values: CompactValues,
}

#[derive(Debug)]
enum WritePlan {
    Source(WriteSource),
    // An omitted chunk can be filled in by the service during reconciliation.
    ResumeChunk(OnceLock<usize>),
}

// Writer creation is synchronous. Routing layers select the destination before
// the operator submits the first range through the entire writer stack.
#[derive(Debug)]
struct WriteSource {
    size: u64,
    options: OpWriter,
    // Effective request size and total limit for the last selected destination.
    target: Mutex<(u64, Option<u64>)>,
}

const OP_WRITE_APPEND: u16 = 1;
const OP_WRITE_IF_NOT_EXISTS: u16 = 1 << 1;

#[repr(usize)]
enum WriteField {
    ContentType,
    ContentDisposition,
    ContentEncoding,
    ContentLanguage,
    CacheControl,
    IfMatch,
    IfNoneMatch,
    IfVersionMatch,
    IfVersionNotMatch,
    UserMetadata,
    Expires,
    Checksum,
    ResumeToken,
}

impl std::fmt::Debug for OpWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpWrite")
            .field("resume_token", &self.resume_token().map(|_| "<redacted>"))
            .field("append", &self.append())
            .field("concurrent", &self.concurrent)
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

impl OpWrite {
    /// Return the opaque session to reconcile before accepting data.
    pub fn resume_token(&self) -> Option<&str> {
        string_value(&self.values, WriteField::ResumeToken as usize)
    }

    /// Effective fixed chunk for a resumable write. Zero selects variable parts.
    /// An omitted setting stays unset until the service restores the checkpoint.
    pub fn resume_chunk(&self) -> Option<usize> {
        match self.plan.as_deref() {
            Some(WritePlan::ResumeChunk(chunk)) => chunk.get().copied(),
            _ => None,
        }
    }

    /// Restore the checkpoint's chunk before the operator buffers any new data.
    /// Reject a conflicting explicit setting, including an explicit zero.
    pub fn restore_resume_chunk(&self, size: usize) -> Result<()> {
        if let Some(WritePlan::ResumeChunk(chunk)) = self.plan.as_deref()
            && *chunk.get_or_init(|| size) == size
        {
            return Ok(());
        }
        Err(Error::new(
            ErrorKind::ConfigInvalid,
            "chunk size conflicts with the upload checkpoint",
        ))
    }

    pub(crate) fn set_source(&mut self, size: u64, options: OpWriter, target: Capability) {
        self.plan = Some(Arc::new(WritePlan::Source(WriteSource {
            size,
            options,
            target: Mutex::new((size.max(1), None)),
        })));
        self.route_source(&target);
    }

    /// Select the destination for reader input before forwarding a write to a
    /// different service stack. Nested routes replace the previous selection.
    /// All clones of this operation share the selection during writer creation.
    pub fn route_source(&self, target: &Capability) {
        let Some(WritePlan::Source(source)) = self.plan.as_deref() else {
            return;
        };
        let chunk = if target.write_can_multi() {
            source
                .options
                .calculate_chunk_size(target)
                .0
                .map(|n| n as u64)
                .unwrap_or(source.size)
        } else {
            source.size
        };
        *source.target.lock().unwrap() = (chunk.max(1), target.write_total_max_size());
    }

    /// Returns the total source length and effective request size for a pull write.
    pub fn source(&self) -> Option<(u64, u64)> {
        let WritePlan::Source(source) = self.plan.as_deref()? else {
            return None;
        };
        Some((source.size, source.target.lock().unwrap().0))
    }

    pub(crate) fn source_chunk(&self) -> Result<u64> {
        let Some(WritePlan::Source(source)) = self.plan.as_deref() else {
            unreachable!("reader input")
        };
        let (chunk, limit) = *source.target.lock().unwrap();
        if limit.is_some_and(|max| source.size > max) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "reader input exceeds destination write size limit",
            ));
        }
        Ok(chunk)
    }

    /// Create a new `OpWrite`.
    ///
    /// If input path is not a file path, an error will be returned.
    pub fn new() -> Self {
        Self::default()
    }

    /// Lower `options` against `capability`, validate them, and freeze them into service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if `if_not_changed` has no usable
    /// identity, the encoded options exceed `u16::MAX` bytes, an expected digest
    /// has the wrong length, or a supported expiration is zero. Returns
    /// [`ErrorKind::ConditionNotMatch`] if `if_not_changed` conflicts with an
    /// explicit equality condition, and [`ErrorKind::Unsupported`] if a
    /// correctness-critical write option is unsupported.
    pub fn from_options(
        capability: &Capability,
        options: options::WriteOptions,
    ) -> Result<(Self, OpWriter)> {
        let (args, writer) = Self::lower_options(capability, options)?;
        args.check(capability)?;
        Ok((args, writer))
    }

    fn lower_options(
        capability: &Capability,
        mut options: options::WriteOptions,
    ) -> Result<(Self, OpWriter)> {
        if let Some(metadata) = options.if_not_changed.take() {
            let (target, identity, name) = match select_if_not_changed_identity(
                &metadata,
                capability.write_with_if_version_match(),
            ) {
                Some(IfNotChangedIdentity::Version(version)) => {
                    (&mut options.if_version_match, version, "if_version_match")
                }
                Some(IfNotChangedIdentity::Etag(etag)) => (&mut options.if_match, etag, "if_match"),
                None => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "if_not_changed requires a version or a non-weak ETag",
                    )
                    .with_operation(Operation::Write));
                }
            };

            if let Some(explicit) = target {
                if explicit != identity {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        format!("if_not_changed conflicts with {name}"),
                    )
                    .with_operation(Operation::Write));
                }
            } else {
                *target = Some(identity.to_owned());
            }
        }

        if let Some(checksum) = &options.checksum {
            Self::check_checksum_value(checksum)?;
        }

        let writer = OpWriter {
            chunk: options.chunk.filter(|&chunk| chunk != 0),
        };
        let user_metadata = options.user_metadata.take().map(sorted_user_metadata);
        let checksum = options.checksum.as_ref().map(WriteChecksum::encode);
        let mut flags = 0;
        if options.append {
            flags |= OP_WRITE_APPEND;
        }
        if options.if_not_exists {
            flags |= OP_WRITE_IF_NOT_EXISTS;
        }
        let expires = options.expires.map(|duration| {
            let mut bytes = [0; 12];
            bytes[..8].copy_from_slice(&duration.as_secs().to_le_bytes());
            bytes[8..].copy_from_slice(&duration.subsec_nanos().to_le_bytes());
            bytes
        });
        let fields = [
            options.content_type.as_deref().map(str::as_bytes),
            options.content_disposition.as_deref().map(str::as_bytes),
            options.content_encoding.as_deref().map(str::as_bytes),
            options.content_language.as_deref().map(str::as_bytes),
            options.cache_control.as_deref().map(str::as_bytes),
            options.if_match.as_deref().map(str::as_bytes),
            options.if_none_match.as_deref().map(str::as_bytes),
            options.if_version_match.as_deref().map(str::as_bytes),
            options.if_version_not_match.as_deref().map(str::as_bytes),
            None,
            expires.as_ref().map(<[u8; 12]>::as_slice),
            checksum.as_deref(),
            options.resume_token.as_deref().map(str::as_bytes),
        ];
        let mut lengths = fields.map(|value| value.map(<[u8]>::len));
        lengths[WriteField::UserMetadata as usize] = user_metadata
            .as_deref()
            .map(user_metadata_encoded_len)
            .transpose()
            .map_err(|err| err.with_operation(Operation::Write))?;
        let args = Self {
            concurrent: options.concurrent.max(1),
            plan: if options.resume_token.is_some()
                || (capability.write_with_resume_token() && writer.chunk().is_some())
            {
                let chunk = match options.chunk {
                    None => OnceLock::new(),
                    Some(0) => OnceLock::from(0),
                    Some(_) => OnceLock::from(
                        writer
                            .calculate_chunk_size(capability)
                            .0
                            .expect("explicit chunk"),
                    ),
                };
                Some(Arc::new(WritePlan::ResumeChunk(chunk)))
            } else {
                None
            },
            values: CompactValues::try_encode_with(&lengths, |field, output| match field {
                field if field == WriteField::UserMetadata as usize => {
                    write_user_metadata(
                        user_metadata.as_deref().expect("present field has a value"),
                        output,
                    );
                }
                _ => {
                    output.write(fields[field].expect("present field has a value"));
                }
            })
            .map_err(|err| err.with_operation(Operation::Write))?
            .with_flags(flags),
        };
        Ok((args, writer))
    }

    /// Validate correctness-critical write arguments against `capability`.
    ///
    /// [`crate::Operator`] calls this via [`Self::from_options`]. Layers that
    /// dispatch to a service whose capability is not reflected in the outer
    /// stack (such as routing layers) and callers driving
    /// [`crate::raw::Service`] directly should call this against the target
    /// service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] if any set append, resume token,
    /// expiration, checksum, user metadata, or conditional option is not advertised by
    /// `capability`, or if a full-file checksum is requested on an append.
    /// Returns [`ErrorKind::ConfigInvalid`] if append and a resume token are
    /// combined or if a supported expiration has a zero duration.
    /// The service checks support for the individual
    /// checksum intent before performing I/O.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        if self.resume_token().is_some() {
            if self.append() {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    "append and resume_token are mutually exclusive",
                )
                .with_operation(Operation::Write));
            }
            if !capability.write_with_resume_token() {
                return Err(new_unsupported_error(Operation::Write, "resume_token"));
            }
        }
        if self.append() && !capability.write_can_append() {
            return Err(new_unsupported_error(Operation::Write, "append"));
        }
        if let Some(checksum) = self.checksum() {
            if !capability.write_with_checksum() {
                return Err(new_unsupported_error(Operation::Write, "checksum"));
            }
            if self.append()
                && matches!(
                    checksum,
                    WriteChecksum::Algo(_) | WriteChecksum::Expected(_)
                )
            {
                return Err(new_unsupported_error(
                    Operation::Write,
                    "full-file checksum with append",
                ));
            }
        }
        let expires = self.expires();
        if expires.is_some() && !capability.write_with_expires() {
            return Err(new_unsupported_error(Operation::Write, "expires"));
        }
        if self.user_metadata().is_some() && !capability.write_with_user_metadata() {
            return Err(new_unsupported_error(Operation::Write, "user_metadata"));
        }
        if self.if_not_exists() && !capability.write_with_if_not_exists() {
            return Err(new_unsupported_error(Operation::Write, "if_not_exists"));
        }
        if self.if_match().is_some() && !capability.write_with_if_match() {
            return Err(new_unsupported_error(Operation::Write, "if_match"));
        }
        if let Some(if_none_match) = self.if_none_match()
            && !capability.write_with_if_none_match()
        {
            let mut err = new_unsupported_error(Operation::Write, "if_none_match");
            if if_none_match == "*" && capability.write_with_if_not_exists() {
                err = err.with_context("hint", "use if_not_exists instead");
            }
            return Err(err);
        }
        if self.if_version_match().is_some() && !capability.write_with_if_version_match() {
            return Err(new_unsupported_error(Operation::Write, "if_version_match"));
        }
        if self.if_version_not_match().is_some() && !capability.write_with_if_version_not_match() {
            return Err(new_unsupported_error(
                Operation::Write,
                "if_version_not_match",
            ));
        }
        // Preserve the priority of existing capability checks over expiration value validation.
        if expires.is_some_and(|expires| expires.is_zero()) {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "expires must be greater than zero",
            )
            .with_operation(Operation::Write));
        }

        Ok(())
    }

    /// Get the append from op.
    ///
    /// The append is the flag to indicate that this write operation is an append operation.
    #[inline]
    pub fn append(&self) -> bool {
        self.values.flags() & OP_WRITE_APPEND != 0
    }

    /// Return the requested checksum verification for this write.
    #[inline]
    pub fn checksum(&self) -> Option<WriteChecksum> {
        self.values
            .get(WriteField::Checksum as usize)
            .map(WriteChecksum::decode)
    }

    /// Set the checksum intent and validate the resulting write arguments.
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] for an expected digest of the wrong
    /// length or when the resulting compact block exceeds `u16::MAX` bytes,
    /// and [`ErrorKind::Unsupported`] for an unsupported option.
    pub fn with_checksum(
        mut self,
        checksum: WriteChecksum,
        capability: &Capability,
    ) -> Result<Self> {
        if self.source().is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "streaming writes do not support checksums",
            ));
        }
        Self::check_checksum_value(&checksum)?;
        self.values = self
            .values
            .try_replace(WriteField::Checksum as usize, &checksum.encode())
            .map_err(|err| err.with_operation(Operation::Write))?;
        self.check(capability)?;
        Ok(self)
    }

    fn check_checksum_value(checksum: &WriteChecksum) -> Result<()> {
        if let WriteChecksum::Expected(checksum) = checksum
            && checksum.value.len() != checksum.algo.digest_len()
        {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                format!(
                    "checksum {:?} requires a {}-byte digest, got {} bytes",
                    checksum.algo,
                    checksum.algo.digest_len(),
                    checksum.value.len()
                ),
            )
            .with_operation(Operation::Write));
        }
        Ok(())
    }

    /// Get the content type from option
    #[inline]
    pub fn content_type(&self) -> Option<&str> {
        string_value(&self.values, WriteField::ContentType as usize)
    }

    /// Get the content disposition from option
    #[inline]
    pub fn content_disposition(&self) -> Option<&str> {
        string_value(&self.values, WriteField::ContentDisposition as usize)
    }

    /// Get the content encoding from option
    #[inline]
    pub fn content_encoding(&self) -> Option<&str> {
        string_value(&self.values, WriteField::ContentEncoding as usize)
    }

    /// Get the Content-Language value.
    #[inline]
    pub fn content_language(&self) -> Option<&str> {
        string_value(&self.values, WriteField::ContentLanguage as usize)
    }

    /// Get the cache control from option
    #[inline]
    pub fn cache_control(&self) -> Option<&str> {
        string_value(&self.values, WriteField::CacheControl as usize)
    }

    /// Get the concurrent.
    #[inline]
    pub fn concurrent(&self) -> usize {
        self.concurrent
    }

    /// Get If-Match from option
    #[inline]
    pub fn if_match(&self) -> Option<&str> {
        string_value(&self.values, WriteField::IfMatch as usize)
    }

    /// Get If-None-Match from option
    #[inline]
    pub fn if_none_match(&self) -> Option<&str> {
        string_value(&self.values, WriteField::IfNoneMatch as usize)
    }

    /// Get the version match condition.
    #[inline]
    pub fn if_version_match(&self) -> Option<&str> {
        string_value(&self.values, WriteField::IfVersionMatch as usize)
    }

    /// Get the version non-match condition.
    #[inline]
    pub fn if_version_not_match(&self) -> Option<&str> {
        string_value(&self.values, WriteField::IfVersionNotMatch as usize)
    }

    /// Get If-Not-Exist from option
    #[inline]
    pub fn if_not_exists(&self) -> bool {
        self.values.flags() & OP_WRITE_IF_NOT_EXISTS != 0
    }

    /// Returns whether at least one conditional option is set.
    ///
    /// Value-bearing options are set when present. Boolean options are set only
    /// when their value is `true`.
    #[inline]
    pub fn is_conditional(&self) -> bool {
        self.if_not_exists()
            || self.if_match().is_some()
            || self.if_none_match().is_some()
            || self.if_version_match().is_some()
            || self.if_version_not_match().is_some()
    }

    /// Get the user defined metadata from the op
    #[inline]
    pub fn user_metadata(&self) -> Option<UserMetadata<'_>> {
        self.values
            .get(WriteField::UserMetadata as usize)
            .map(UserMetadata::new)
    }

    /// Returns the lifetime requested for the new file.
    pub fn expires(&self) -> Option<Duration> {
        self.values.get(WriteField::Expires as usize).map(|bytes| {
            let (seconds, nanos) = bytes.split_at(8);
            Duration::new(
                u64::from_le_bytes(seconds.try_into().expect("encoded seconds")),
                u32::from_le_bytes(nanos.try_into().expect("encoded nanoseconds")),
            )
        })
    }

    /// Set the Content-Language value.
    ///
    /// # Panics
    /// Panics when the compact value block, including its index, exceeds `u16::MAX` bytes.
    pub fn with_content_language(mut self, v: &str) -> Self {
        self.values = self
            .values
            .replace(WriteField::ContentLanguage as usize, v.as_bytes());
        self
    }

    #[doc(hidden)]
    pub fn into_content_type(mut self, value: &str) -> Self {
        self.values = self
            .values
            .replace(WriteField::ContentType as usize, value.as_bytes());
        self
    }
}

/// Arguments for `writer` operation.
#[derive(Debug, Clone, Default)]
pub struct OpWriter {
    chunk: Option<usize>,
}

impl OpWriter {
    pub(crate) fn calculate_chunk_size(&self, cap: &Capability) -> (Option<usize>, bool) {
        let min_size = cap
            .write_multi_min_size()
            .map(|size| usize::try_from(size).unwrap_or(usize::MAX));
        let max_size = cap
            .write_multi_max_size()
            .map(|size| usize::try_from(size).unwrap_or(usize::MAX));
        let option_chunk = self.chunk();

        let exact = option_chunk.is_some();
        let chunk_size = option_chunk.or(min_size).map(|mut size| {
            if let Some(v) = max_size {
                size = size.min(v);
            }
            if let Some(v) = min_size {
                size = size.max(v);
            }

            size
        });

        (chunk_size, exact)
    }

    /// Create a new `OpWriter`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Get the chunk from op.
    ///
    /// The chunk is used by service to decide the chunk size of the underlying writer.
    pub fn chunk(&self) -> Option<usize> {
        self.chunk
    }

    /// Set the writer chunk size. A value of `0` clears the chunk size.
    ///
    /// If chunk is set, the data will be chunked by the underlying writer.
    ///
    /// ## NOTE
    ///
    /// Service could have their own minimum chunk size while perform write
    /// operations like multipart uploads. So the chunk size may be larger than
    /// the given buffer size.
    pub fn with_chunk(mut self, chunk: usize) -> Self {
        self.chunk = (chunk != 0).then_some(chunk);
        self
    }
}

/// Arguments for `compose` operation.
#[derive(Debug, Clone, Default)]
pub struct OpCompose {
    concurrent: usize,
    flags: u8,
    values: CompactValues,
}

const OP_COMPOSE_IF_NOT_EXISTS: u8 = 1;

#[repr(usize)]
enum ComposeField {
    ContentType,
    ContentDisposition,
    ContentEncoding,
    CacheControl,
    IfMatch,
    IfNoneMatch,
    IfVersionMatch,
    IfVersionNotMatch,
    UserMetadata,
}

impl OpCompose {
    /// Create a new `OpCompose`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Lower `options` against `capability`, validate them, and freeze them into service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if `if_not_changed` has no usable
    /// identity or the encoded options exceed `u16::MAX` bytes. Returns
    /// [`ErrorKind::ConditionNotMatch`] if `if_not_changed` conflicts with an
    /// explicit equality condition, and [`ErrorKind::Unsupported`] if composition
    /// or an enabled compose option is unsupported.
    pub fn from_options(
        capability: &Capability,
        mut options: options::ComposeOptions,
    ) -> Result<Self> {
        if let Some(metadata) = options.if_not_changed.take() {
            let (target, identity, name) = match select_if_not_changed_identity(
                &metadata,
                capability.compose_with_if_version_match(),
            ) {
                Some(IfNotChangedIdentity::Version(version)) => {
                    (&mut options.if_version_match, version, "if_version_match")
                }
                Some(IfNotChangedIdentity::Etag(etag)) => (&mut options.if_match, etag, "if_match"),
                None => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "if_not_changed requires a version or a non-weak ETag",
                    )
                    .with_operation(Operation::Compose));
                }
            };

            if let Some(explicit) = target {
                if explicit != identity {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        format!("if_not_changed conflicts with {name}"),
                    )
                    .with_operation(Operation::Compose));
                }
            } else {
                *target = Some(identity.to_owned());
            }
        }

        let user_metadata = options.user_metadata.take().map(sorted_user_metadata);
        let fields = [
            options.content_type.as_deref().map(str::as_bytes),
            options.content_disposition.as_deref().map(str::as_bytes),
            options.content_encoding.as_deref().map(str::as_bytes),
            options.cache_control.as_deref().map(str::as_bytes),
            options.if_match.as_deref().map(str::as_bytes),
            options.if_none_match.as_deref().map(str::as_bytes),
            options.if_version_match.as_deref().map(str::as_bytes),
            options.if_version_not_match.as_deref().map(str::as_bytes),
            None,
        ];
        let mut lengths = fields.map(|value| value.map(<[u8]>::len));
        lengths[ComposeField::UserMetadata as usize] = user_metadata
            .as_deref()
            .map(user_metadata_encoded_len)
            .transpose()
            .map_err(|err| err.with_operation(Operation::Compose))?;
        let args = Self {
            concurrent: options.concurrent.max(1),
            flags: if options.if_not_exists {
                OP_COMPOSE_IF_NOT_EXISTS
            } else {
                0
            },
            values: CompactValues::try_encode_with(&lengths, |field, output| match field {
                field if field == ComposeField::UserMetadata as usize => {
                    write_user_metadata(
                        user_metadata.as_deref().expect("present field has a value"),
                        output,
                    );
                }
                _ => {
                    output.write(fields[field].expect("present field has a value"));
                }
            })
            .map_err(|err| err.with_operation(Operation::Compose))?,
        };
        args.check(capability)?;
        Ok(args)
    }

    /// Validate compose operation and arguments against `capability`.
    ///
    /// [`crate::Operator`] calls this via [`Self::from_options`]. Layers that
    /// dispatch to a service whose capability is not reflected in the outer
    /// stack (such as routing layers) and callers driving
    /// [`crate::raw::Service`] directly should call this against the target
    /// service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] if `capability` lacks composition,
    /// requested user metadata, or a requested condition. Presentation headers
    /// are best-effort.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        if !capability.compose() {
            return Err(new_unsupported_error(Operation::Compose, ""));
        }
        if self.if_not_exists() && !capability.compose_with_if_not_exists() {
            return Err(new_unsupported_error(Operation::Compose, "if_not_exists"));
        }
        if self.if_match().is_some() && !capability.compose_with_if_match() {
            return Err(new_unsupported_error(Operation::Compose, "if_match"));
        }
        if self.if_none_match().is_some() && !capability.compose_with_if_none_match() {
            return Err(new_unsupported_error(Operation::Compose, "if_none_match"));
        }
        if self.if_version_match().is_some() && !capability.compose_with_if_version_match() {
            return Err(new_unsupported_error(
                Operation::Compose,
                "if_version_match",
            ));
        }
        if self.if_version_not_match().is_some() && !capability.compose_with_if_version_not_match()
        {
            return Err(new_unsupported_error(
                Operation::Compose,
                "if_version_not_match",
            ));
        }
        if self.user_metadata().is_some() && !capability.compose_with_user_metadata() {
            return Err(new_unsupported_error(Operation::Compose, "user_metadata"));
        }

        Ok(())
    }

    /// Get the maximum concurrent composition task count.
    pub fn concurrent(&self) -> usize {
        self.concurrent.max(1)
    }

    /// Get destination Content-Type metadata.
    pub fn content_type(&self) -> Option<&str> {
        string_value(&self.values, ComposeField::ContentType as usize)
    }

    /// Get destination Content-Disposition metadata.
    pub fn content_disposition(&self) -> Option<&str> {
        string_value(&self.values, ComposeField::ContentDisposition as usize)
    }

    /// Get destination Content-Encoding metadata.
    pub fn content_encoding(&self) -> Option<&str> {
        string_value(&self.values, ComposeField::ContentEncoding as usize)
    }

    /// Get destination Cache-Control metadata.
    pub fn cache_control(&self) -> Option<&str> {
        string_value(&self.values, ComposeField::CacheControl as usize)
    }

    /// Get destination user metadata.
    pub fn user_metadata(&self) -> Option<UserMetadata<'_>> {
        self.values
            .get(ComposeField::UserMetadata as usize)
            .map(UserMetadata::new)
    }

    /// Get the destination ETag match condition.
    pub fn if_match(&self) -> Option<&str> {
        string_value(&self.values, ComposeField::IfMatch as usize)
    }

    /// Get the destination ETag non-match condition.
    pub fn if_none_match(&self) -> Option<&str> {
        string_value(&self.values, ComposeField::IfNoneMatch as usize)
    }

    /// Get the destination version match condition.
    pub fn if_version_match(&self) -> Option<&str> {
        string_value(&self.values, ComposeField::IfVersionMatch as usize)
    }

    /// Get the destination version non-match condition.
    pub fn if_version_not_match(&self) -> Option<&str> {
        string_value(&self.values, ComposeField::IfVersionNotMatch as usize)
    }

    /// Get whether composition requires a missing destination.
    pub fn if_not_exists(&self) -> bool {
        self.flags & OP_COMPOSE_IF_NOT_EXISTS != 0
    }

    /// Returns whether at least one conditional option is set.
    ///
    /// Value-bearing options are set when present. Boolean options are set only
    /// when their value is `true`.
    #[inline]
    pub fn is_conditional(&self) -> bool {
        self.if_not_exists()
            || self.if_match().is_some()
            || self.if_none_match().is_some()
            || self.if_version_match().is_some()
            || self.if_version_not_match().is_some()
    }

    #[doc(hidden)]
    pub fn into_content_type(mut self, value: &str) -> Self {
        self.values = self
            .values
            .replace(ComposeField::ContentType as usize, value.as_bytes());
        self
    }
}

/// Arguments for `copy` operation.
#[derive(Debug, Clone, Default)]
pub struct OpCopy {
    concurrent: usize,
    chunk: Option<usize>,
    source_content_length_hint: Option<u64>,
    flags: u8,
    values: CompactValues,
}

const OP_COPY_IF_NOT_EXISTS: u8 = 1;
const OP_COPY_REPLACE_METADATA: u8 = 1 << 1;

#[repr(usize)]
enum CopyField {
    IfMatch,
    IfNoneMatch,
    IfVersionMatch,
    IfVersionNotMatch,
    SourceVersion,
    ContentType,
    ContentLanguage,
    ContentDisposition,
    ContentEncoding,
    CacheControl,
    UserMetadata,
}

impl OpCopy {
    /// Create a new `OpCopy`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Lower `options` against `capability`, validate them, and freeze them into service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if `if_not_changed` has no usable
    /// identity, metadata is supplied without enabling `replace_metadata`, or
    /// the encoded options exceed `u16::MAX` bytes. Returns
    /// [`ErrorKind::ConditionNotMatch`] if `if_not_changed` conflicts with an
    /// explicit equality condition, and [`ErrorKind::Unsupported`] if an enabled
    /// copy option is unsupported.
    pub fn from_options(
        capability: &Capability,
        mut options: options::CopyOptions,
    ) -> Result<Self> {
        Self::validate_metadata_options(&options)?;

        if let Some(metadata) = options.if_not_changed.take() {
            let (target, identity, name) = match select_if_not_changed_identity(
                &metadata,
                capability.copy_with_if_version_match(),
            ) {
                Some(IfNotChangedIdentity::Version(version)) => {
                    (&mut options.if_version_match, version, "if_version_match")
                }
                Some(IfNotChangedIdentity::Etag(etag)) => (&mut options.if_match, etag, "if_match"),
                None => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "if_not_changed requires a version or a non-weak ETag",
                    )
                    .with_operation(Operation::Copy));
                }
            };

            if let Some(explicit) = target {
                if explicit != identity {
                    return Err(Error::new(
                        ErrorKind::ConditionNotMatch,
                        format!("if_not_changed conflicts with {name}"),
                    )
                    .with_operation(Operation::Copy));
                }
            } else {
                *target = Some(identity.to_owned());
            }
        }

        let user_metadata = options.user_metadata.take().map(sorted_user_metadata);
        let fields = [
            options.if_match.as_deref().map(str::as_bytes),
            options.if_none_match.as_deref().map(str::as_bytes),
            options.if_version_match.as_deref().map(str::as_bytes),
            options.if_version_not_match.as_deref().map(str::as_bytes),
            options.source_version.as_deref().map(str::as_bytes),
            options.content_type.as_deref().map(str::as_bytes),
            options.content_language.as_deref().map(str::as_bytes),
            options.content_disposition.as_deref().map(str::as_bytes),
            options.content_encoding.as_deref().map(str::as_bytes),
            options.cache_control.as_deref().map(str::as_bytes),
            None,
        ];
        let mut lengths = fields.map(|value| value.map(<[u8]>::len));
        lengths[CopyField::UserMetadata as usize] = user_metadata
            .as_deref()
            .map(user_metadata_encoded_len)
            .transpose()
            .map_err(|err| err.with_operation(Operation::Copy))?;
        let args = Self {
            concurrent: options.concurrent.max(1),
            chunk: options.chunk.filter(|&chunk| chunk != 0),
            source_content_length_hint: options.source_content_length_hint,
            flags: if options.if_not_exists {
                OP_COPY_IF_NOT_EXISTS
            } else {
                0
            },
            values: CompactValues::try_encode_with(&lengths, |field, output| match field {
                field if field == CopyField::UserMetadata as usize => {
                    write_user_metadata(
                        user_metadata.as_deref().expect("present field has a value"),
                        output,
                    );
                }
                _ => {
                    output.write(fields[field].expect("present field has a value"));
                }
            })
            .map_err(|err| err.with_operation(Operation::Copy))?,
        }
        .with_replace_metadata(options.replace_metadata);
        args.check(capability)?;
        Ok(args)
    }

    /// Validate correctness-critical copy arguments against `capability`.
    ///
    /// [`crate::Operator`] calls this via [`Self::from_options`]. Layers that
    /// dispatch to a service whose capability is not reflected in the outer
    /// stack (such as routing layers) and callers driving
    /// [`crate::raw::Service`] directly should call this against the target
    /// service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if metadata is supplied without
    /// enabling `replace_metadata`. Returns [`ErrorKind::Unsupported`] if a
    /// requested metadata mode, user metadata, source version, or conditional
    /// option is unsupported.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        Self::validate_metadata(
            self.replace_metadata(),
            self.user_metadata().is_some()
                || self.content_type().is_some()
                || self.content_language().is_some()
                || self.content_disposition().is_some()
                || self.content_encoding().is_some()
                || self.cache_control().is_some(),
        )?;
        if self.replace_metadata() && !capability.copy_with_replace_metadata() {
            return Err(new_unsupported_error(Operation::Copy, "replace_metadata"));
        }
        if self.user_metadata().is_some() && !capability.copy_with_user_metadata() {
            return Err(new_unsupported_error(Operation::Copy, "user_metadata"));
        }
        if self.if_not_exists() && !capability.copy_with_if_not_exists() {
            return Err(new_unsupported_error(Operation::Copy, "if_not_exists"));
        }
        if self.if_match().is_some() && !capability.copy_with_if_match() {
            return Err(new_unsupported_error(Operation::Copy, "if_match"));
        }
        if self.if_none_match().is_some() && !capability.copy_with_if_none_match() {
            return Err(new_unsupported_error(Operation::Copy, "if_none_match"));
        }
        if self.if_version_match().is_some() && !capability.copy_with_if_version_match() {
            return Err(new_unsupported_error(Operation::Copy, "if_version_match"));
        }
        if self.if_version_not_match().is_some() && !capability.copy_with_if_version_not_match() {
            return Err(new_unsupported_error(
                Operation::Copy,
                "if_version_not_match",
            ));
        }
        if self.source_version().is_some() && !capability.copy_with_source_version() {
            return Err(new_unsupported_error(Operation::Copy, "source_version"));
        }

        Ok(())
    }

    /// Get if_not_exists flag.
    #[inline]
    pub fn if_not_exists(&self) -> bool {
        self.flags & OP_COPY_IF_NOT_EXISTS != 0
    }

    /// Get if_match condition.
    #[inline]
    pub fn if_match(&self) -> Option<&str> {
        string_value(&self.values, CopyField::IfMatch as usize)
    }

    /// Get the destination ETag non-match condition.
    #[inline]
    pub fn if_none_match(&self) -> Option<&str> {
        string_value(&self.values, CopyField::IfNoneMatch as usize)
    }

    /// Get the current destination version match condition.
    #[inline]
    pub fn if_version_match(&self) -> Option<&str> {
        string_value(&self.values, CopyField::IfVersionMatch as usize)
    }

    /// Get the current destination version non-match condition.
    #[inline]
    pub fn if_version_not_match(&self) -> Option<&str> {
        string_value(&self.values, CopyField::IfVersionNotMatch as usize)
    }

    /// Returns whether at least one conditional option is set.
    ///
    /// Value-bearing options are set when present. Boolean options are set only
    /// when their value is `true`.
    #[inline]
    pub fn is_conditional(&self) -> bool {
        self.if_not_exists()
            || self.if_match().is_some()
            || self.if_none_match().is_some()
            || self.if_version_match().is_some()
            || self.if_version_not_match().is_some()
    }

    /// Get source version from the operation.
    #[inline]
    pub fn source_version(&self) -> Option<&str> {
        string_value(&self.values, CopyField::SourceVersion as usize)
    }

    pub(crate) fn validate_metadata_options(options: &options::CopyOptions) -> Result<()> {
        Self::validate_metadata(
            options.replace_metadata,
            options.user_metadata.is_some()
                || options.content_type.is_some()
                || options.content_language.is_some()
                || options.content_disposition.is_some()
                || options.content_encoding.is_some()
                || options.cache_control.is_some(),
        )
    }

    fn validate_metadata(replace_metadata: bool, has_metadata: bool) -> Result<()> {
        if !replace_metadata && has_metadata {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "copy metadata options require replace_metadata=true",
            )
            .with_operation(Operation::Copy));
        }
        Ok(())
    }

    /// Whether to replace the destination's whole metadata set.
    #[inline]
    pub fn replace_metadata(&self) -> bool {
        self.flags & OP_COPY_REPLACE_METADATA != 0
    }

    /// Set whether to replace the destination's whole metadata set.
    ///
    /// Call [`Self::check`] before dispatching modified arguments.
    pub fn with_replace_metadata(mut self, replace_metadata: bool) -> Self {
        if replace_metadata {
            self.flags |= OP_COPY_REPLACE_METADATA;
        } else {
            self.flags &= !OP_COPY_REPLACE_METADATA;
        }
        self
    }

    /// Get the replacement destination Content-Type.
    #[inline]
    pub fn content_type(&self) -> Option<&str> {
        string_value(&self.values, CopyField::ContentType as usize)
    }

    /// Get the replacement destination Content-Language.
    #[inline]
    pub fn content_language(&self) -> Option<&str> {
        string_value(&self.values, CopyField::ContentLanguage as usize)
    }

    /// Get the replacement destination Content-Disposition.
    #[inline]
    pub fn content_disposition(&self) -> Option<&str> {
        string_value(&self.values, CopyField::ContentDisposition as usize)
    }

    /// Get the replacement destination Content-Encoding.
    #[inline]
    pub fn content_encoding(&self) -> Option<&str> {
        string_value(&self.values, CopyField::ContentEncoding as usize)
    }

    /// Get the replacement destination Cache-Control.
    #[inline]
    pub fn cache_control(&self) -> Option<&str> {
        string_value(&self.values, CopyField::CacheControl as usize)
    }

    /// Get the replacement destination user metadata.
    #[inline]
    pub fn user_metadata(&self) -> Option<UserMetadata<'_>> {
        self.values
            .get(CopyField::UserMetadata as usize)
            .map(UserMetadata::new)
    }

    /// Get the concurrent tasks for the copy operation.
    pub fn concurrent(&self) -> usize {
        self.concurrent.max(1)
    }

    /// Get the chunk size for the copy operation.
    pub fn chunk(&self) -> Option<usize> {
        self.chunk
    }

    /// Get source content length hint from the copy operation.
    pub fn source_content_length_hint(&self) -> Option<u64> {
        self.source_content_length_hint
    }
}

/// Arguments for `rename` operation.
#[derive(Debug, Clone, Default)]
pub struct OpRename {
    /// Whether the rename should fail when the destination already exists.
    ///
    /// If `true`, the rename succeeds only when the destination does not exist.
    /// If `false`, the rename uses OpenDAL's default overwrite behavior.
    if_not_exists: bool,
}

impl OpRename {
    /// Create a new `OpRename`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set whether the rename should fail when the destination already exists.
    ///
    /// If `true`, the rename succeeds only when the destination does not exist.
    /// If `false`, the rename uses OpenDAL's default overwrite behavior.
    ///
    /// ## Service Implementation
    ///
    /// Check [`crate::Capability::rename_with_if_not_exists`] before setting this to
    /// `true`. A service might return `ErrorKind::Unsupported` if it cannot
    /// enforce the condition.
    pub fn with_if_not_exists(mut self, if_not_exists: bool) -> Self {
        self.if_not_exists = if_not_exists;
        self
    }

    /// Return whether the rename should fail when the destination already exists.
    pub fn if_not_exists(&self) -> bool {
        self.if_not_exists
    }

    /// Returns whether the boolean conditional option is set to `true`.
    #[inline]
    pub fn is_conditional(&self) -> bool {
        self.if_not_exists()
    }

    /// Validate rename `options` against `capability` and freeze them into
    /// service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] when `if_not_exists` is enabled
    /// without [`Capability::rename_with_if_not_exists`].
    pub fn from_options(capability: &Capability, options: options::RenameOptions) -> Result<Self> {
        let args = Self::from(options);
        args.check(capability)?;
        Ok(args)
    }

    /// Validate correctness-critical rename arguments against `capability`.
    ///
    /// [`crate::Operator`] calls this via [`Self::from_options`]. Layers that
    /// dispatch to a service whose capability is not reflected in the outer
    /// stack (such as routing layers) and callers driving
    /// [`crate::raw::Service`] directly should call this against the target
    /// service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::Unsupported`] if `if_not_exists` is set without
    /// [`Capability::rename_with_if_not_exists`].
    pub fn check(&self, capability: &Capability) -> Result<()> {
        if self.if_not_exists() && !capability.rename_with_if_not_exists() {
            return Err(new_unsupported_error(Operation::Rename, "if_not_exists"));
        }

        Ok(())
    }
}

impl From<options::RenameOptions> for OpRename {
    fn from(value: options::RenameOptions) -> Self {
        Self {
            if_not_exists: value.if_not_exists,
        }
    }
}

/// Arguments for `restore` operation.
#[derive(Debug, Clone, Default)]
pub struct OpRestore {
    flags: u8,
    values: CompactValues,
}

const OP_RESTORE_IF_NOT_EXISTS: u8 = 1;

impl OpRestore {
    /// Create a new `OpRestore`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the version to restore.
    #[inline]
    pub fn version(&self) -> Option<&str> {
        string_value(&self.values, 0)
    }

    /// Return whether the restore should fail if the path currently exists.
    #[inline]
    pub fn if_not_exists(&self) -> bool {
        self.flags & OP_RESTORE_IF_NOT_EXISTS != 0
    }

    /// Returns whether the boolean conditional option is set to `true`.
    #[inline]
    pub fn is_conditional(&self) -> bool {
        self.if_not_exists()
    }

    /// Validate restore `options` against `capability` and freeze them into
    /// service-ready arguments.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] when `if_not_exists` is set without
    /// `version` or the encoded options exceed `u16::MAX` bytes, and
    /// [`ErrorKind::Unsupported`] when `capability` does not support restore or
    /// an enabled restore option.
    pub fn from_options(capability: &Capability, options: options::RestoreOptions) -> Result<Self> {
        let args =
            Self::encode_options(options).map_err(|err| err.with_operation(Operation::Restore))?;
        args.check(capability)?;
        Ok(args)
    }

    /// Validate restore operation and arguments against `capability`.
    ///
    /// [`crate::Operator`] calls this via [`Self::from_options`]. Layers that
    /// dispatch to a service whose capability is not reflected in the outer
    /// stack (such as routing layers) and callers driving
    /// [`crate::raw::Service`] directly should call this against the target
    /// service's capability.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::ConfigInvalid`] if `if_not_exists` is set without a
    /// `version`, and [`ErrorKind::Unsupported`] if restore or any set restore
    /// option is not advertised by `capability`.
    pub fn check(&self, capability: &Capability) -> Result<()> {
        if self.if_not_exists() && self.version().is_none() {
            return Err(Error::new(
                ErrorKind::ConfigInvalid,
                "if_not_exists requires a restore version",
            )
            .with_operation(Operation::Restore));
        }
        if !capability.restore() {
            return Err(new_unsupported_error(Operation::Restore, ""));
        }
        if self.version().is_some() && !capability.restore_with_version() {
            return Err(new_unsupported_error(Operation::Restore, "version"));
        }
        if self.if_not_exists() && !capability.restore_with_if_not_exists() {
            return Err(new_unsupported_error(Operation::Restore, "if_not_exists"));
        }

        Ok(())
    }

    fn encode_options(value: options::RestoreOptions) -> Result<Self> {
        Ok(Self {
            flags: if value.if_not_exists {
                OP_RESTORE_IF_NOT_EXISTS
            } else {
                0
            },
            values: CompactValues::try_encode(&[value.version.as_deref().map(str::as_bytes)])?,
        })
    }
}

impl From<options::RestoreOptions> for OpRestore {
    fn from(value: options::RestoreOptions) -> Self {
        Self::encode_options(value).expect("restore options fit in compact storage")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Metadata;
    use crate::MetadataBuilder;
    use crate::{Checksum, ChecksumAlgo};

    fn condition_metadata() -> Metadata {
        let mut metadata = MetadataBuilder::file(42);
        metadata
            .etag("etag")
            .version("version")
            .user_metadata([("owner".to_owned(), "opendal".to_owned())]);
        metadata.build()
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn compact_operation_layouts() {
        assert_eq!(size_of::<OpRead>(), 16);
        assert_eq!(size_of::<OpStat>(), 16);
        assert_eq!(size_of::<OpWrite>(), 32);
        assert_eq!(size_of::<OpCompose>(), 32);
        assert_eq!(size_of::<OpDelete>(), 24);
        assert_eq!(size_of::<OpCopy>(), 64);
        assert_eq!(size_of::<OpList>(), 32);
        assert_eq!(size_of::<OpRestore>(), 24);
    }

    #[test]
    fn raw_chunk_setters_clear_zero() {
        assert_eq!(OpReader::new().with_chunk(16).with_chunk(0).chunk(), None);
        assert_eq!(OpWriter::new().with_chunk(16).with_chunk(0).chunk(), None);
    }

    #[test]
    fn copy_options_chunk_uses_default_for_zero() {
        for (chunk, expected) in [(None, None), (Some(0), None), (Some(16), Some(16))] {
            let args = OpCopy::from_options(
                &Capability::default(),
                options::CopyOptions {
                    chunk,
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(args.chunk(), expected);
        }
    }

    #[test]
    fn read_options_roundtrip() {
        let modified = Timestamp::new(-1, -123).unwrap();
        let unmodified = Timestamp::new(2, 456).unwrap();
        let options = options::ReadOptions {
            version: Some("version".to_owned()),
            if_match: Some("etag".to_owned()),
            if_none_match: Some("other-etag".to_owned()),
            if_version_match: Some("version-match".to_owned()),
            if_version_not_match: Some("version-not-match".to_owned()),
            if_modified_since: Some(modified),
            if_unmodified_since: Some(unmodified),
            content_length_hint: Some(42),
            checksum: true,
            chunk: Some(0),
            override_content_type: Some("text/plain".to_owned()),
            override_cache_control: Some("no-cache".to_owned()),
            override_content_disposition: Some("attachment".to_owned()),
            ..Default::default()
        };
        let (_, args, reader) = options.into();

        assert_eq!(reader.chunk(), None);
        assert_eq!(args.version(), Some("version"));
        assert_eq!(args.if_match(), Some("etag"));
        assert_eq!(args.if_none_match(), Some("other-etag"));
        assert_eq!(args.if_version_match(), Some("version-match"));
        assert_eq!(args.if_version_not_match(), Some("version-not-match"));
        assert_eq!(args.if_modified_since(), Some(modified));
        assert_eq!(args.if_unmodified_since(), Some(unmodified));
        assert_eq!(args.content_length_hint(), Some(42));
        assert_eq!(args.override_content_type(), Some("text/plain"));
        assert_eq!(args.override_cache_control(), Some("no-cache"));
        assert_eq!(args.override_content_disposition(), Some("attachment"));
        assert!(args.is_conditional());
        assert!(args.checksum());

        let stat = OpStat::from_read(&args);
        assert!(stat.checksum());
        let suffix = OpStat::for_suffix_length(&args).unwrap();
        assert!(suffix.is_suffix_length_lookup());
        assert!(suffix.checksum());
        assert_eq!(suffix.version(), Some("version"));
        assert_eq!(stat.if_modified_since(), Some(modified));
        assert_eq!(stat.override_cache_control(), Some("no-cache"));

        let cleared = args.clone().with_checksum(false);
        assert!(!cleared.checksum());
        assert!(!OpStat::from_read(&cleared).checksum());
        assert!(cleared.with_checksum(true).same_read(&args));
    }

    #[test]
    fn checksum_hints_fit_a_full_read_block() {
        let cap = Capability::default();
        let mut options = options::ReadOptions {
            override_content_type: Some("x".repeat(65_531)),
            ..Default::default()
        };
        let (_, read, _) = OpRead::from_options(&cap, options.clone()).unwrap();
        let required = read
            .clone()
            .with_required_checksum_for_zero_offset()
            .with_checksum_for_zero_offset();
        assert!(required.requires_checksum_for_zero_offset());
        assert!(required.checksum_for_range(BytesRange::default()));
        assert!(!required.checksum_for_range(BytesRange::new(1, None)));
        let explicit = required
            .with_checksum(true)
            .with_required_checksum_for_zero_offset();
        assert!(explicit.checksum_for_range(BytesRange::new(1, None)));
        assert!(OpStat::from_read(&explicit).checksum());
        assert_eq!(
            explicit.override_content_type(),
            options.override_content_type.as_deref()
        );
        assert!(explicit.with_checksum(false).same_read(&read));

        options.override_content_type.as_mut().unwrap().push('x');
        assert_eq!(
            OpRead::from_options(&cap, options).unwrap_err().kind(),
            ErrorKind::ConfigInvalid
        );
    }

    #[test]
    fn checksum_hint_keeps_default_raw_options_empty() {
        let (_, read, _) = options::ReadOptions::default().into();
        let (reader, _) = options::ReaderOptions::default().into();
        let stat = OpStat::from(options::StatOptions::default());
        assert!(read.values.as_encoded().is_none());
        assert!(reader.values.as_encoded().is_none());
        assert!(stat.values.as_encoded().is_none());

        let read = read.with_checksum(true);
        assert!(read.checksum());
        assert!(!read.is_conditional());
        assert!(read.with_checksum(false).values.as_encoded().is_none());

        let automatic = reader.with_checksum_for_zero_offset();
        assert!(!OpStat::from_read(&automatic).checksum());
        assert!(!automatic.checksum_for_range(BytesRange::new(0, Some(0))));
        assert!(automatic.with_checksum(false).values.as_encoded().is_none());
    }

    #[test]
    fn write_options_preserve_owned_views() {
        let expires = Duration::new(u64::MAX, 123_456_789);
        let (args, _) = OpWrite::from_options(
            &Capability::new()
                .with_write_can_append(true)
                .with_write_with_expires(true)
                .with_write_with_user_metadata(true)
                .with_write_with_if_match(true)
                .with_write_with_if_none_match(true)
                .with_write_with_if_version_match(true)
                .with_write_with_if_version_not_match(true)
                .with_write_with_if_not_exists(true),
            options::WriteOptions {
                append: true,
                expires: Some(expires),
                concurrent: 4,
                content_type: Some("text/plain".to_owned()),
                content_disposition: Some("attachment".to_owned()),
                content_encoding: Some("gzip".to_owned()),
                content_language: Some("en-US".to_owned()),
                cache_control: Some("no-cache".to_owned()),
                if_match: Some("etag".to_owned()),
                if_none_match: Some("other-etag".to_owned()),
                if_version_match: Some("version-match".to_owned()),
                if_version_not_match: Some("version-not-match".to_owned()),
                if_not_exists: true,
                user_metadata: Some(HashMap::from([("owner".to_owned(), "opendal".to_owned())])),
                ..Default::default()
            },
        )
        .unwrap();

        assert!(args.append());
        assert_eq!(args.concurrent(), 4);
        assert_eq!(args.content_type(), Some("text/plain"));
        assert_eq!(args.content_disposition(), Some("attachment"));
        assert_eq!(args.content_encoding(), Some("gzip"));
        assert_eq!(args.cache_control(), Some("no-cache"));
        assert_eq!(args.if_match(), Some("etag"));
        assert_eq!(args.if_none_match(), Some("other-etag"));
        assert_eq!(args.if_version_match(), Some("version-match"));
        assert_eq!(args.if_version_not_match(), Some("version-not-match"));
        assert!(args.if_not_exists());
        assert_eq!(args.user_metadata().unwrap().get("owner"), Some("opendal"));
        assert_eq!(args.expires(), Some(expires));
        assert_eq!(OpWrite::default().expires(), None);
        assert!(args.is_conditional());
        assert_eq!(args.content_language(), Some("en-US"));
        assert_eq!(OpWrite::default().content_language(), None);
        let changed = args.clone().with_content_language("fr-CA, en");
        assert_eq!(changed.content_language(), Some("fr-CA, en"));
        assert_eq!(changed.expires(), Some(expires));
        assert_eq!(args.content_language(), Some("en-US"));
    }

    #[test]
    fn write_options_preserve_subsecond_expiration() {
        let expires = Duration::from_nanos(1);
        let (args, _) = OpWrite::from_options(
            &Capability::new().with_write_with_expires(true),
            options::WriteOptions {
                expires: Some(expires),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(args.expires(), Some(expires));
    }

    #[test]
    fn presign_rejects_options_that_require_direct_execution() {
        let cap = Capability::new()
            .with_presign_write(true)
            .with_presign_delete(true)
            .with_presign_read(true)
            .with_write_can_append(true)
            .with_write_with_expires(true)
            .with_delete_with_recursive(true);
        let expire = Duration::from_secs(60);
        let append = options::WriteOptions {
            append: true,
            ..Default::default()
        };
        let expires = options::WriteOptions {
            expires: Some(expire),
            ..Default::default()
        };
        let recursive = options::DeleteOptions {
            recursive: true,
            ..Default::default()
        };
        let suffix = options::ReadOptions {
            range: BytesRange::suffix(3),
            content_length_hint: Some(10),
            ..Default::default()
        };
        assert!(OpWrite::from_options(&cap, append.clone()).is_ok());
        assert!(OpWrite::from_options(&cap, expires.clone()).is_ok());
        assert!(OpDelete::from_options(&cap, recursive.clone()).is_ok());
        for (result, option) in [
            (OpPresign::from_write(&cap, append, expire), "append"),
            (OpPresign::from_write(&cap, expires, expire), "expires"),
            (OpPresign::from_delete(&cap, recursive, expire), "recursive"),
            (OpPresign::from_read(&cap, suffix, expire), "suffix range"),
        ] {
            let err = result.unwrap_err();
            assert_eq!(err.kind(), ErrorKind::Unsupported);
            assert!(err.message().contains(option));
        }
    }

    #[test]
    fn write_checksum_checks_capability_and_append() {
        let supported = Capability::new()
            .with_write_with_checksum(true)
            .with_write_can_append(true);
        let unsupported = supported.with_write_with_checksum(false);
        for (intent, append_allowed) in [
            (WriteChecksum::Any, true),
            (WriteChecksum::Fast, true),
            (WriteChecksum::Algo(ChecksumAlgo::Crc64Nvme), false),
            (
                Checksum::new(ChecksumAlgo::Crc32c, [1, 2, 3, 4]).into(),
                false,
            ),
        ] {
            let options = options::WriteOptions {
                checksum: Some(intent.clone()),
                ..Default::default()
            };
            let (args, _) = OpWrite::from_options(&supported, options.clone()).unwrap();
            assert_eq!(args.checksum(), Some(intent.clone()));
            assert_eq!(
                args.check(&unsupported).unwrap_err().kind(),
                ErrorKind::Unsupported
            );

            let append = OpWrite::from_options(
                &supported,
                options::WriteOptions {
                    append: true,
                    ..options
                },
            );
            if append_allowed {
                assert_eq!(append.unwrap().0.checksum(), Some(intent));
            } else {
                assert_eq!(append.unwrap_err().kind(), ErrorKind::Unsupported);
            }
        }
        assert_eq!(OpWrite::default().checksum(), None);
    }

    #[test]
    fn write_checksum_injection_preserves_other_fields_and_checks_options() {
        let capability = Capability::new()
            .with_write_with_checksum(true)
            .with_write_with_if_not_exists(true);
        let (args, _) = OpWrite::from_options(
            &capability,
            options::WriteOptions {
                if_not_exists: true,
                content_type: Some("text/plain".to_owned()),
                ..Default::default()
            },
        )
        .unwrap();
        let with_checksum = args
            .clone()
            .with_checksum(WriteChecksum::Fast, &capability)
            .unwrap();
        assert!(with_checksum.if_not_exists());
        assert_eq!(with_checksum.content_type(), Some("text/plain"));
        assert_eq!(with_checksum.checksum(), Some(WriteChecksum::Fast));
        assert_eq!(args.checksum(), None);
        let error = args
            .with_checksum(WriteChecksum::Any, &Capability::default())
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }

    #[test]
    fn write_checksum_replacement_checks_the_resulting_block_size() {
        let cap = Capability::default().with_write_with_checksum(true);
        let (args, _) = OpWrite::from_options(
            &cap,
            options::WriteOptions {
                content_type: Some("x".repeat(65_528)),
                checksum: Some(WriteChecksum::Fast),
                ..Default::default()
            },
        )
        .unwrap();
        let args = args.with_checksum(WriteChecksum::Any, &cap).unwrap();
        assert_eq!(args.checksum(), Some(WriteChecksum::Any));
        let err = args
            .with_checksum(WriteChecksum::Algo(ChecksumAlgo::Crc32c), &cap)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn write_checksum_rejects_wrong_digest_length() {
        let checksum: WriteChecksum = Checksum::new(ChecksumAlgo::Sha256, [0; 31]).into();
        let capability = Capability::default();
        let err = OpWrite::from_options(
            &capability,
            options::WriteOptions {
                checksum: Some(checksum.clone()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        let err = OpWrite::default()
            .with_checksum(checksum, &capability)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn compose_options_preserve_owned_views() {
        let args = OpCompose::from_options(
            &Capability::new()
                .with_compose(true)
                .with_compose_with_if_match(true)
                .with_compose_with_if_none_match(true)
                .with_compose_with_if_version_match(true)
                .with_compose_with_if_version_not_match(true)
                .with_compose_with_if_not_exists(true)
                .with_compose_with_user_metadata(true),
            options::ComposeOptions {
                concurrent: 4,
                content_type: Some("text/plain".to_owned()),
                content_disposition: Some("attachment".to_owned()),
                content_encoding: Some("gzip".to_owned()),
                cache_control: Some("no-cache".to_owned()),
                if_match: Some("etag".to_owned()),
                if_none_match: Some("other-etag".to_owned()),
                if_version_match: Some("version-match".to_owned()),
                if_version_not_match: Some("version-not-match".to_owned()),
                if_not_exists: true,
                user_metadata: Some(HashMap::from([("owner".to_owned(), "opendal".to_owned())])),
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(args.concurrent(), 4);
        assert_eq!(args.content_type(), Some("text/plain"));
        assert_eq!(args.content_disposition(), Some("attachment"));
        assert_eq!(args.content_encoding(), Some("gzip"));
        assert_eq!(args.cache_control(), Some("no-cache"));
        assert_eq!(args.if_match(), Some("etag"));
        assert_eq!(args.if_none_match(), Some("other-etag"));
        assert_eq!(args.if_version_match(), Some("version-match"));
        assert_eq!(args.if_version_not_match(), Some("version-not-match"));
        assert!(args.if_not_exists());
        assert_eq!(args.user_metadata().unwrap().get("owner"), Some("opendal"));
        assert!(args.is_conditional());
    }

    #[test]
    fn options_lower_if_not_changed_before_freeze() {
        let condition = condition_metadata();
        let capability = Capability::new()
            .with_write_with_if_match(true)
            .with_write_with_if_version_match(true)
            .with_delete_with_if_match(true)
            .with_copy_with_if_match(true)
            .with_compose(true)
            .with_compose_with_if_match(true)
            .with_compose_with_source_if_match(true);
        let (write, _) = OpWrite::from_options(
            &capability,
            options::WriteOptions {
                if_not_changed: Some(condition.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(write.if_match(), None);
        assert_eq!(write.if_version_match(), Some("version"));

        let delete = OpDelete::from_options(
            &capability,
            options::DeleteOptions {
                if_not_changed: Some(condition.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(delete.if_match(), Some("etag"));
        assert_eq!(delete.if_version_match(), None);

        let copy = OpCopy::from_options(
            &capability,
            options::CopyOptions {
                if_not_changed: Some(condition.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(copy.if_match(), Some("etag"));
        assert_eq!(copy.if_version_match(), None);

        let compose = OpCompose::from_options(
            &capability,
            options::ComposeOptions {
                if_not_changed: Some(condition.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(compose.if_match(), Some("etag"));
        assert_eq!(compose.if_version_match(), None);

        let compose_source = OpRead::from_compose_source_options(
            &capability,
            options::ComposeSourceOptions {
                if_not_changed: Some(condition.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(compose_source.if_match(), Some("etag"));
        assert_eq!(compose_source.version(), None);

        let compose_source = OpRead::from_compose_source_options(
            &Capability::new().with_compose_with_source_version(true),
            options::ComposeSourceOptions {
                if_not_changed: Some(condition),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(compose_source.if_match(), None);
        assert_eq!(compose_source.version(), Some("version"));
    }

    #[test]
    fn if_not_changed_rejects_a_weak_etag_without_a_version() {
        let capability = Capability::default();
        let mut metadata = MetadataBuilder::unknown();
        metadata.etag(r#"W/"tag""#);
        let condition = Some(metadata.build());

        let err = OpWrite::from_options(
            &capability,
            options::WriteOptions {
                if_not_changed: condition.clone(),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = OpDelete::from_options(
            &capability,
            options::DeleteOptions {
                if_not_changed: condition.clone(),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = OpCopy::from_options(
            &capability,
            options::CopyOptions {
                if_not_changed: condition.clone(),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = OpCompose::from_options(
            &capability,
            options::ComposeOptions {
                if_not_changed: condition.clone(),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = OpRead::from_compose_source_options(
            &capability,
            options::ComposeSourceOptions {
                if_not_changed: condition,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn if_not_changed_falls_back_to_version_for_a_weak_etag() {
        let capability = Capability::new()
            .with_write_with_if_version_match(true)
            .with_delete_with_if_version_match(true)
            .with_copy_with_if_version_match(true)
            .with_compose(true)
            .with_compose_with_if_version_match(true)
            .with_compose_with_source_version(true);
        let mut metadata = MetadataBuilder::unknown();
        metadata.etag(r#"W/"tag""#).version("v1");
        let condition = Some(metadata.build());

        let (write, _) = OpWrite::from_options(
            &capability,
            options::WriteOptions {
                if_not_changed: condition.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(write.if_match(), None);
        assert_eq!(write.if_version_match(), Some("v1"));

        let delete = OpDelete::from_options(
            &capability,
            options::DeleteOptions {
                if_not_changed: condition.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(delete.if_match(), None);
        assert_eq!(delete.if_version_match(), Some("v1"));

        let copy = OpCopy::from_options(
            &capability,
            options::CopyOptions {
                if_not_changed: condition.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(copy.if_match(), None);
        assert_eq!(copy.if_version_match(), Some("v1"));

        let compose = OpCompose::from_options(
            &capability,
            options::ComposeOptions {
                if_not_changed: condition.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(compose.if_match(), None);
        assert_eq!(compose.if_version_match(), Some("v1"));

        let source = OpRead::from_compose_source_options(
            &capability,
            options::ComposeSourceOptions {
                if_not_changed: condition,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(source.if_match(), None);
        assert_eq!(source.version(), Some("v1"));
    }

    #[test]
    fn delete_copy_list_and_restore_options_roundtrip() {
        let delete = OpDelete::from_options(
            &Capability::new()
                .with_delete_with_version(true)
                .with_delete_with_recursive(true)
                .with_delete_with_if_match(true),
            options::DeleteOptions {
                version: Some("version".to_owned()),
                recursive: true,
                if_match: Some("etag".to_owned()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(delete.version(), Some("version"));
        assert!(delete.recursive());
        assert_eq!(delete.if_match(), Some("etag"));
        assert!(delete.is_conditional());

        let copy = OpCopy::from_options(
            &Capability::new()
                .with_copy_with_if_not_exists(true)
                .with_copy_with_if_version_match(true)
                .with_copy_with_source_version(true),
            options::CopyOptions {
                if_not_exists: true,
                if_version_match: Some("destination-version".to_owned()),
                source_version: Some("source-version".to_owned()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(copy.if_not_exists());
        assert_eq!(copy.if_version_match(), Some("destination-version"));
        assert_eq!(copy.source_version(), Some("source-version"));
        assert!(copy.is_conditional());
        assert!(copy.user_metadata().is_none());

        let copy = OpCopy::from_options(
            &Capability::new()
                .with_copy_with_if_match(true)
                .with_copy_with_replace_metadata(true)
                .with_copy_with_user_metadata(true),
            options::CopyOptions {
                if_match: Some("etag".to_owned()),
                replace_metadata: true,
                content_type: Some("text/plain".to_owned()),
                content_language: Some("fr-CA, en".to_owned()),
                content_disposition: Some("attachment".to_owned()),
                content_encoding: Some("gzip".to_owned()),
                cache_control: Some("no-cache".to_owned()),
                user_metadata: Some(HashMap::from([("mtime".to_owned(), "42".to_owned())])),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(copy.if_match(), Some("etag"));
        assert!(copy.replace_metadata());
        assert_eq!(copy.content_type(), Some("text/plain"));
        assert_eq!(copy.content_language(), Some("fr-CA, en"));
        assert_eq!(copy.content_disposition(), Some("attachment"));
        assert_eq!(copy.content_encoding(), Some("gzip"));
        assert_eq!(copy.cache_control(), Some("no-cache"));
        assert_eq!(copy.user_metadata().unwrap().get("mtime"), Some("42"));
        assert_eq!(
            copy.with_replace_metadata(false)
                .check(&Capability::new())
                .unwrap_err()
                .kind(),
            ErrorKind::ConfigInvalid
        );

        let list: OpList = options::ListOptions {
            limit: Some(100),
            start_after: Some("marker".to_owned()),
            resume_token: None,
            recursive: true,
            versions: true,
            deleted: true,
            glob: Some("**/*.jpg".to_owned()),
        }
        .into();
        assert_eq!(list.limit(), Some(100));
        assert_eq!(list.start_after(), Some("marker"));
        assert_eq!(list.glob(), Some("**/*.jpg"));
        assert!(list.recursive());
        assert!(list.versions());
        assert!(list.deleted());

        let mut list = list.with_glob("é/*.txt");
        assert_eq!(list.glob(), Some("é/*.txt"));
        list.clear_glob();
        assert_eq!(list.glob(), None);
        assert_eq!(list.start_after(), Some("marker"));

        let restore: OpRestore = options::RestoreOptions {
            version: Some("version".to_owned()),
            if_not_exists: true,
        }
        .into();
        assert_eq!(restore.version(), Some("version"));
        assert!(restore.if_not_exists());
        assert!(restore.is_conditional());
    }

    #[test]
    fn read_and_stat_options_compact_size_bounds() {
        let capability = Capability::new()
            .with_read_with_if_match(true)
            .with_read_with_version(true)
            .with_stat_with_version(true)
            .with_compose_with_source_version(true);
        // Version and the empty checksum flag each have an offset.
        let version = "v".repeat(u16::MAX as usize - 6);
        let mut stat_options = options::StatOptions {
            version: Some(version.clone()),
            checksum: true,
            ..Default::default()
        };
        let stat = OpStat::from_options(&capability, stat_options.clone()).unwrap();
        assert_eq!(stat.version(), Some(version.as_str()));
        assert!(stat.checksum());
        stat_options.version.as_mut().unwrap().push('v');
        let err = OpStat::from_options(&capability, stat_options).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let mut read_options = options::ReadOptions {
            version: Some(version),
            checksum: true,
            ..Default::default()
        };
        let (_, read, _) = OpRead::from_options(&capability, read_options.clone()).unwrap();
        assert_eq!(read.version(), read_options.version.as_deref());
        assert!(read.checksum());
        read_options.if_match = Some("etag".to_owned());
        let err = OpRead::from_options(&capability, read_options).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let oversized_version = "v".repeat(u16::MAX as usize - 3);
        let err = OpRead::from_reader_options(
            &capability,
            options::ReaderOptions {
                version: Some(oversized_version.clone()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = OpRead::from_compose_source_options(
            &capability,
            options::ComposeSourceOptions {
                version: Some(oversized_version),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn delete_and_restore_options_compact_size_bounds() {
        let capability = Capability::new()
            .with_delete_with_version(true)
            .with_restore(true)
            .with_restore_with_version(true);
        let mut version = "v".repeat(u16::MAX as usize - 4);
        let restore = OpRestore::from_options(
            &capability,
            options::RestoreOptions {
                version: Some(version.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(restore.version(), Some(version.as_str()));

        version.push('v');
        let err = OpRestore::from_options(
            &capability,
            options::RestoreOptions {
                version: Some(version.clone()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = OpDelete::from_options(
            &capability,
            options::DeleteOptions {
                version: Some(version),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn write_user_metadata_compact_size_bounds() {
        let capability = Capability::new().with_write_with_user_metadata(true);
        let key = "owner";
        // One field has a 4-byte outer index and one pair has a 6-byte inner index.
        let max_value_len = u16::MAX as usize - key.len() - 10;
        let value = "v".repeat(max_value_len);
        let (write, _) = OpWrite::from_options(
            &capability,
            options::WriteOptions {
                user_metadata: Some(HashMap::from([(key.to_owned(), value.clone())])),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            write.user_metadata().unwrap().get(key),
            Some(value.as_str())
        );

        // The first value exceeds the outer block limit, the second exceeds the inner limit.
        for value_len in [max_value_len + 1, max_value_len + 5] {
            let err = OpWrite::from_options(
                &capability,
                options::WriteOptions {
                    user_metadata: Some(HashMap::from([(key.to_owned(), "v".repeat(value_len))])),
                    ..Default::default()
                },
            )
            .unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
        }
    }

    #[test]
    fn copy_and_compose_user_metadata_compact_size_bounds() {
        let capability = Capability::new()
            .with_copy_with_replace_metadata(true)
            .with_copy_with_user_metadata(true)
            .with_compose(true)
            .with_compose_with_user_metadata(true);
        let user_metadata = Some(HashMap::from([(
            "owner".to_owned(),
            "v".repeat(u16::MAX as usize),
        )]));
        let err = OpCopy::from_options(
            &capability,
            options::CopyOptions {
                replace_metadata: true,
                user_metadata: user_metadata.clone(),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        let err = OpCompose::from_options(
            &capability,
            options::ComposeOptions {
                user_metadata,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }

    #[test]
    fn if_not_changed_conflict_precedes_compact_size_check() {
        let capability = Capability::new().with_write_with_if_match(true);
        let err = OpWrite::from_options(
            &capability,
            options::WriteOptions {
                if_match: Some("v".repeat(u16::MAX as usize)),
                if_not_changed: Some(condition_metadata()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConditionNotMatch);
    }

    #[test]
    fn write_checkpoints_are_private_and_cannot_be_presigned() {
        let cap = Capability::new()
            .with_write(true)
            .with_write_with_resume_token(true)
            .with_presign_write(true);
        let options = options::WriteOptions {
            resume_token: Some("private".into()),
            ..Default::default()
        };
        let (args, _) = OpWrite::from_options(&cap, options.clone()).unwrap();
        assert_eq!(args.resume_token(), Some("private"));
        for debug in [format!("{options:?}"), format!("{args:?}")] {
            assert!(debug.contains("<redacted>"));
            assert!(!debug.contains("private"));
        }
        assert_eq!(
            OpPresign::from_write(&cap, options, Duration::from_secs(60))
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
    }

    #[test]
    fn list_checkpoints_are_redacted() {
        let options = options::ListOptions {
            resume_token: Some("0:private".to_owned()),
            ..Default::default()
        };
        let args = OpList::from(options.clone());
        assert_eq!(args.resume_token(), Some("0:private"));
        for debug in [format!("{options:?}"), format!("{args:?}")] {
            assert!(debug.contains("<redacted>"));
            assert!(!debug.contains("private"));
        }
    }

    #[test]
    fn test_op_list_from_options_compact_size_bounds() {
        let cap = Capability::new()
            .with_list_with_start_after(true)
            .with_list_with_glob(true);

        // Single field header is u16 bitmap + u16 offset = 4 bytes.
        let max_single_len = u16::MAX as usize - 2 * size_of::<u16>();
        let exact_start_after = "a".repeat(max_single_len);
        let op = OpList::from_options(
            &cap,
            options::ListOptions {
                start_after: Some(exact_start_after.clone()),
                ..Default::default()
            },
        )
        .expect("start_after at exact 64 KiB boundary must succeed");
        assert_eq!(op.start_after(), Some(exact_start_after.as_str()));

        let err = OpList::from_options(
            &cap,
            options::ListOptions {
                start_after: Some("a".repeat(max_single_len + 1)),
                ..Default::default()
            },
        )
        .expect_err("oversized start_after without glob must return ConfigInvalid");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);

        // Two-field header is u16 bitmap + 2 * u16 offsets = 6 bytes.
        let max_pair_len = u16::MAX as usize - 3 * size_of::<u16>();
        let start_after = "s".repeat(40_000);
        let glob = "g".repeat(max_pair_len - start_after.len());
        let op = OpList::from_options(
            &cap,
            options::ListOptions {
                start_after: Some(start_after.clone()),
                glob: Some(glob.clone()),
                ..Default::default()
            },
        )
        .expect("combined start_after and glob at exact 64 KiB boundary must succeed");
        assert_eq!(op.start_after(), Some(start_after.as_str()));
        assert_eq!(op.glob(), Some(glob.as_str()));

        let err = OpList::from_options(
            &cap,
            options::ListOptions {
                start_after: Some(start_after),
                glob: Some("g".repeat(max_pair_len - 40_000 + 1)),
                ..Default::default()
            },
        )
        .expect_err("oversized combined start_after and glob must return ConfigInvalid");
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }
}
