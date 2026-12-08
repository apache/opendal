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

#![deny(missing_docs)]

//! Request native write checksums and verify stored full-object checksums during reads.

mod reader;

use std::sync::Arc;

use opendal_core::raw::*;
use opendal_core::{
    Capability, ChecksumAlgo, Error, ErrorKind, Hints, OperationContext, Result, WriteChecksum,
};

use crate::reader::ChecksumReader;

/// The checksum policy that [`ChecksumLayer`] applies to writes without an explicit checksum.
///
/// Convert a policy to [`WriteChecksum`] to apply it to an individual write.
/// A caller-supplied digest applies to one write through [`WriteChecksum::Expected`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WriteChecksumPolicy {
    /// Apply [`WriteChecksum::Any`] to writes.
    Any,
    /// Apply [`WriteChecksum::Fast`] to writes.
    Fast,
    /// Apply [`WriteChecksum::Algo`] with this algorithm to writes.
    Algo(ChecksumAlgo),
}

impl From<WriteChecksumPolicy> for WriteChecksum {
    fn from(policy: WriteChecksumPolicy) -> Self {
        match policy {
            WriteChecksumPolicy::Any => Self::Any,
            WriteChecksumPolicy::Fast => Self::Fast,
            WriteChecksumPolicy::Algo(algo) => Self::Algo(algo),
        }
    }
}

/// Request native write checksums and verify stored full-object checksums during reads.
///
/// By default the layer requests [`WriteChecksumPolicy::Fast`] on writes without
/// an explicit checksum. In best-effort mode, the layer uses the original write
/// arguments if validation or writer selection rejects the policy as unsupported.
/// Explicit checksums take precedence. The layer uses streaming `Writer::copy_from`
/// when a write policy is configured and the inner service advertises write checksums.
///
/// Read verification is enabled by default. Whole-object reads without a supported
/// checksum succeed unless [`Self::with_require_read`] is enabled. A
/// mismatch returns a permanent [`ChecksumMismatch`](opendal_core::ErrorKind::ChecksumMismatch).
/// When the response reports the object length, the layer checks the digest
/// before delivering the final buffer. If the length is unknown, it checks at
/// EOF. Earlier buffers may already have reached the caller.
///
/// Read verification requests a checksum on unbounded and nonempty bounded
/// forward reads starting at offset zero.
/// A prefix read or the first chunk of a chunked read can therefore request a
/// checksum. The layer keeps the original range and uses the object length from
/// the response to verify whole-object coverage for bounded forward and suffix
/// reads. Partial reads and reads with unknown coverage are exempt even when a
/// checksum is required.
///
/// Place this layer outside the retry layer to verify the entire stream across
/// a resumed read. Outside a cache layer, verification uses the checksum on the response the
/// cache returns. Inside a cache layer, verification applies to origin reads.
///
/// # Operator configuration
///
/// With `layers=checksum`, set options under `layer.checksum.*`.
///
/// - `write` defaults to `fast` and accepts `none`, `any`, `fast`,
///   `crc32c`, `crc64nvme`, `crc64ecma`, `md5`, `sha1`, and `sha256`.
///   `none` disables the write policy and its requirement.
/// - `require_write` defaults to `false`.
/// - `verify_read` defaults to `true`. Disabling it also disables the read requirement.
/// - `require_read` defaults to `false`.
///
/// Booleans accept `true`, `false`, `on`, and `off`, ignoring ASCII case.
#[derive(Clone, Debug)]
pub struct ChecksumLayer {
    write: Option<WriteChecksumPolicy>,
    require_write: bool,
    verify_read: bool,
    require_read: bool,
}

impl Default for ChecksumLayer {
    fn default() -> Self {
        Self {
            write: Some(WriteChecksumPolicy::Fast),
            require_write: false,
            verify_read: true,
            require_read: false,
        }
    }
}

impl ChecksumLayer {
    /// Create a layer with best-effort checksums on writes and verification on reads.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the checksum policy for writes without an explicit checksum.
    ///
    /// Pass `None` to disable injection and the requirement configured by
    /// [`Self::with_require_write`].
    pub fn with_write(mut self, policy: impl Into<Option<WriteChecksumPolicy>>) -> Self {
        self.write = policy.into();
        self
    }

    /// Require support for the configured write checksum policy.
    ///
    /// When the policy is active, writes using it return
    /// [`Unsupported`](ErrorKind::Unsupported) if the service cannot apply it.
    pub fn with_require_write(mut self, required: bool) -> Self {
        self.require_write = required;
        self
    }

    /// Enable or disable read verification.
    ///
    /// Disabling verification also disables automatic checksum requests and
    /// the requirement configured by [`Self::with_require_read`].
    pub fn with_verify_read(mut self, enabled: bool) -> Self {
        self.verify_read = enabled;
        self
    }

    /// Require a supported checksum for recognizable whole-object reads.
    ///
    /// If verification is enabled and the response has no supported checksum,
    /// the read returns [`Unsupported`](opendal_core::ErrorKind::Unsupported).
    pub fn with_require_read(mut self, required: bool) -> Self {
        self.require_read = required;
        self
    }
}

/// Register the `checksum` layer with an operator registry.
///
/// See [`ChecksumLayer`] for supported configuration options.
pub fn register_checksum_layer(registry: &opendal_core::OperatorRegistry) {
    registry.register_layer("checksum", |options| {
        let mut layer = ChecksumLayer::new();
        if let Some(value) = options.get("write") {
            use opendal_core::ChecksumAlgo;

            layer.write = match value.as_str() {
                "none" => None,
                "any" => Some(WriteChecksumPolicy::Any),
                "fast" => Some(WriteChecksumPolicy::Fast),
                "crc32c" => Some(WriteChecksumPolicy::Algo(ChecksumAlgo::Crc32c)),
                "crc64nvme" => Some(WriteChecksumPolicy::Algo(ChecksumAlgo::Crc64Nvme)),
                "crc64ecma" => Some(WriteChecksumPolicy::Algo(ChecksumAlgo::Crc64Ecma)),
                "md5" => Some(WriteChecksumPolicy::Algo(ChecksumAlgo::Md5)),
                "sha1" => Some(WriteChecksumPolicy::Algo(ChecksumAlgo::Sha1)),
                "sha256" => Some(WriteChecksumPolicy::Algo(ChecksumAlgo::Sha256)),
                _ => {
                    return Err(Error::new(
                        ErrorKind::ConfigInvalid,
                        "unknown write checksum policy",
                    )
                    .with_context("option", "write"));
                }
            };
        }
        for (option, enabled) in [
            ("require_write", &mut layer.require_write),
            ("verify_read", &mut layer.verify_read),
            ("require_read", &mut layer.require_read),
        ] {
            if let Some(value) = options.get(option) {
                *enabled = match value.to_ascii_lowercase().as_str() {
                    "true" | "on" => true,
                    "false" | "off" => false,
                    _ => {
                        return Err(Error::new(
                            ErrorKind::ConfigInvalid,
                            "expected true, false, on, or off",
                        )
                        .with_context("option", option));
                    }
                };
            }
        }
        Ok(layer)
    });
}

impl Layer for ChecksumLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        if self.write.is_none() && !self.verify_read {
            return inner;
        }
        Arc::new(ChecksumService {
            inner,
            layer: self.clone(),
        })
    }
}

#[derive(Debug)]
struct ChecksumService {
    inner: Servicer,
    layer: ChecksumLayer,
}

impl Service for ChecksumService {
    type Reader = ChecksumReader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        let mut capability = self.inner.capability();
        if self.layer.write.is_some() && capability.write_with_checksum() {
            // The public writer selects copy dispatch before this layer injects its policy.
            capability = capability.with_write_can_copy_from(false);
        }
        capability
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        let args = if !self.layer.verify_read {
            args
        } else if self.layer.require_read {
            args.with_required_checksum_for_zero_offset()
        } else {
            args.with_checksum_for_zero_offset()
        };
        let inner = self.inner.read(ctx, path, args)?;
        Ok(ChecksumReader::new(
            inner,
            self.layer.verify_read,
            self.layer.require_read,
        ))
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        let (Some(policy), None) = (self.layer.write, args.checksum()) else {
            return self.inner.write(ctx, path, args);
        };

        let capability = self.inner.capability();
        if !capability.write_with_checksum() {
            if self.layer.require_write {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    "write checksum policy requires native write checksum support",
                )
                .with_operation(Operation::Write));
            }
            return self.inner.write(ctx, path, args);
        }

        let result = args
            .clone()
            .with_checksum(policy.into(), &capability)
            .and_then(|injected| self.inner.write(ctx, path, injected));
        // The synchronous factory validates and selects a writer before any I/O.
        match result {
            Err(err) if err.kind() == ErrorKind::Unsupported && !self.layer.require_write => {
                self.inner.write(ctx, path, args)
            }
            result => result,
        }
    }

    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        self.inner.delete(ctx)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<Self::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, path, args).await
    }
}
