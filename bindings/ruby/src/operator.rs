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

#![allow(
    rustdoc::broken_intra_doc_links,
    reason = "YARD's syntax for documentation"
)]
#![allow(rustdoc::invalid_html_tags, reason = "YARD's syntax for documentation")]
#![allow(rustdoc::bare_urls, reason = "YARD's syntax for documentation")]

use std::collections::HashMap;
use std::time::Duration;

use magnus::Error;
use magnus::Integer;
use magnus::RHash;
use magnus::RModule;
use magnus::RString;
use magnus::Ruby;
use magnus::Symbol;
use magnus::TryConvert;
use magnus::Value;
use magnus::error::ErrorType;
use magnus::method;
use magnus::prelude::*;
use magnus::r_hash::ForEach;
use magnus::scan_args::get_kwargs;
use magnus::scan_args::scan_args;

use crate::capability::{Capability, Hints};
use crate::io::Io;
use crate::lister::Lister;
use crate::metadata::Metadata;
use crate::operator_info::OperatorInfo;
use crate::presigned_request::PresignedRequest;
use crate::*;

// Handle `Integer` before `f64` to preserve exact 64-bit integer lifetimes while
// still accepting `Float` and `ActiveSupport::Duration` via numeric conversion.
// Zero and upper-bound lifetime limits remain service-specific and are validated
// by the underlying signer.
fn parse_expire(ruby: &Ruby, val: Value) -> Result<Duration, Error> {
    if let Some(int) = Integer::from_value(val) {
        let secs = int.to_u64().map_err(|_| {
            Error::new(
                ruby.exception_arg_error(),
                "expire must be a non-negative duration in seconds",
            )
        })?;
        return Ok(Duration::from_secs(secs));
    }

    let secs = f64::try_convert(val)?;
    Duration::try_from_secs_f64(secs).map_err(|err| {
        Error::new(
            ruby.exception_arg_error(),
            format!("invalid expire duration: {err}"),
        )
    })
}

// Require a Ruby `Integer` directly rather than `Integer::try_convert`, which
// calls `rb_to_int` and truncates floats (e.g. `-0.5` -> `0`) before range
// validation.
fn parse_u64_option(ruby: &Ruby, val: Value, name: &str) -> Result<u64, Error> {
    let int = Integer::from_value(val).ok_or_else(|| {
        Error::new(
            ruby.exception_type_error(),
            format!("{name} must be an Integer"),
        )
    })?;
    int.to_u64().map_err(|_| {
        Error::new(
            ruby.exception_arg_error(),
            format!("{name} must be a non-negative 64-bit integer"),
        )
    })
}

fn parse_timestamp(ruby: &Ruby, val: Value) -> Result<ocore::Timestamp, Error> {
    let time = magnus::time::Time::try_convert(val)?;
    let ts = time.timespec()?;
    let nsec = i32::try_from(ts.tv_nsec).map_err(|_| {
        Error::new(
            ruby.exception_arg_error(),
            format!("invalid timestamp nanoseconds: {}", ts.tv_nsec),
        )
    })?;
    ocore::Timestamp::new(ts.tv_sec, nsec)
        .map_err(|err| Error::new(ruby.exception_arg_error(), err.to_string()))
}

// Reject truthy non-booleans (such as `"false"`) rather than using Ruby truthiness.
fn parse_strict_bool(ruby: &Ruby, val: Value, name: &str) -> Result<bool, Error> {
    if val.is_kind_of(ruby.class_false_class()) {
        Ok(false)
    } else if val.is_kind_of(ruby.class_true_class()) {
        Ok(true)
    } else {
        Err(Error::new(
            ruby.exception_type_error(),
            format!("{name} must be true or false"),
        ))
    }
}

/// @yard
/// The entrypoint for operating with file services and files.
#[magnus::wrap(class = "OpenDal::Operator", free_immediately, size)]
pub struct Operator {
    // We keep a reference to an `Operator` because:
    // 1. Some builder functions exist only with the `Operator` struct.
    // 2. Some builder functions don't exist in the `BlockingOperator`, e.g., `Operator::layer`, builder methods.
    //
    // We don't support async because:
    // 1. Ractor and async is not stable.
    // 2. magnus doesn't release GVL lock during operations yet.
    // 3. Majority of use cases are still blocking.
    //
    // In practice, we will not use operator directly because of the async support.
    pub async_op: ocore::Operator,
    // The cached blocking operator coming from `Operator::blocking`.
    // Important to keep in sync after making changes to the `Operator`.
    //
    // We declare this `BlockingOperator` to state the intent of assumptions instead of
    // getting a `BlockingOperator` for an operation dynamically every time.
    pub blocking_op: ocore::blocking::Operator,
}

impl Operator {
    // Convenience helper to construct operator
    #[inline]
    pub(crate) fn from_operator(operator: ocore::Operator) -> Operator {
        let handle = RUNTIME.handle();
        let _enter = handle.enter();
        let blocking_op = ocore::blocking::Operator::new(operator.clone())
            .expect("initiate blocking operator must succeed");

        Operator {
            async_op: operator,
            blocking_op,
        }
    }
}

impl Operator {
    fn new(
        ruby: &Ruby,
        scheme: String,
        options: Option<HashMap<String, String>>,
    ) -> Result<Self, Error> {
        let options = options.unwrap_or_default();

        let op = ocore::Operator::via_iter(scheme, options)
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))?;

        Ok(Operator::from_operator(op))
    }

    /// @yard
    /// @def read(path)
    /// Reads the whole path into string.
    /// @param path [String]
    /// @return [String]
    fn read(ruby: &Ruby, rb_self: &Self, path: String) -> Result<bytes::Bytes, Error> {
        let buffer = rb_self
            .blocking_op
            .read(&path)
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))?;
        Ok(buffer.to_bytes())
    }

    /// @yard
    /// @def write(path, buffer)
    /// Writes string into given path.
    /// @param path [String]
    /// @param buffer [String]
    /// @return [nil]
    fn write(ruby: &Ruby, rb_self: &Self, path: String, bs: RString) -> Result<(), Error> {
        rb_self
            .blocking_op
            .write(&path, bs.to_bytes())
            .map(|_| ())
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))
    }

    /// @yard
    /// @def stat(path)
    /// Gets current path's metadata **without cache** directly.
    /// @param path
    /// @return [Metadata]
    fn stat(ruby: &Ruby, rb_self: &Self, path: String) -> Result<Metadata, Error> {
        rb_self
            .blocking_op
            .stat(&path)
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))
            .map(Metadata::new)
    }

    /// @yard
    /// @def capability
    /// Gets capabilities of the current operator
    /// @return [Capability]
    fn capability(&self) -> Result<Capability, Error> {
        let capability = self.blocking_op.info().capability();
        Ok(Capability::new(capability))
    }

    /// @yard
    /// @def hints
    /// Gets the storage properties of the composed operator.
    /// @return [OpenDal::Hints]
    fn hints(&self) -> Hints {
        Hints::new(self.blocking_op.info().hints())
    }

    /// @yard
    /// @def create_dir(path)
    /// Creates directory recursively similar as `mkdir -p`
    /// The trailing `/` is optional.
    /// @param path [String]
    /// @return [nil]
    fn create_dir(ruby: &Ruby, rb_self: &Self, path: String) -> Result<(), Error> {
        rb_self
            .blocking_op
            .create_dir(&path)
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))
    }

    /// @yard
    /// @def delete(path, recursive: false)
    /// Deletes a single path by default.
    /// @param path [String] Use a trailing slash to limit recursive deletion to a directory.
    /// @param recursive [Boolean] Delete matching descendants as well.
    /// @return [nil]
    fn delete(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<(), Error> {
        let args = scan_args::<(String,), (), (), (), _, ()>(args)?;
        let (path,) = args.required;
        let kwargs = get_kwargs::<_, (), (Option<Value>,), ()>(args.keywords, &[], &["recursive"])?;
        let (recursive,) = kwargs.optional;
        let mut options = ocore::options::DeleteOptions::default();
        options.recursive = match recursive {
            None => false,
            Some(v) if v.is_kind_of(ruby.class_false_class()) => false,
            Some(v) if v.is_kind_of(ruby.class_true_class()) => true,
            Some(_) => {
                return Err(Error::new(
                    ruby.exception_type_error(),
                    "recursive must be true or false",
                ));
            }
        };
        rb_self
            .blocking_op
            .delete_options(&path, options)
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))
    }

    /// @yard
    /// @def exist?(path)
    /// Returns if this path exists
    /// @param path [String]
    /// @return [Boolean]
    fn exists(ruby: &Ruby, rb_self: &Self, path: String) -> Result<bool, Error> {
        rb_self
            .blocking_op
            .exists(&path)
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))
    }

    /// @yard
    /// @def rename(from, to)
    /// Renames a file from `from` to `to`
    /// @param from [String] a file path
    /// @param to [String] a file path
    /// @return [nil]
    fn rename(ruby: &Ruby, rb_self: &Self, from: String, to: String) -> Result<(), Error> {
        rb_self
            .blocking_op
            .rename(&from, &to)
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))
    }

    /// @yard
    /// @def copy(from, to)
    /// Copies a file from `from` to `to`.
    /// @param from [String] a file path
    /// @param to [String] a file path
    /// @return [nil]
    fn copy(ruby: &Ruby, rb_self: &Self, from: String, to: String) -> Result<(), Error> {
        rb_self
            .blocking_op
            .copy(&from, &to)
            .map(|_| ())
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))
    }

    /// @yard
    /// @def open(path, mode = "r", perm = nil, **opts)
    /// Opens a unidirectional {OpenDal::IO} stream for the given path.
    ///
    /// When called with a block, yields the stream to the block. Normal exit and `break`
    /// close and commit the stream (propagating any close error). If the block raises an
    /// exception, the stream is closed without committing or calling backend `abort` so the
    /// original exception escapes; rollback is not guaranteed if writes are already visible
    /// on the backend.
    ///
    /// Mode flags follow Ruby's `IO` defaults: text-mode reads (`"r"`) use
    /// `Encoding.default_external`, text-mode writes (`"w"`, `"a"`, `"wx"`) write string
    /// bytes as-is, and binary modes (`"rb"`, `"wb"`, `"ab"`, `"wbx"`) use `ASCII-8BIT`.
    /// Explicit `:ENCODING` modes and encoding conversion options raise `ArgumentError`
    /// until streaming transcoding is implemented. Supported modes include reading (`"r"`,
    /// `"rb"`, `File::RDONLY`), overwriting writes (`"w"`, `"wb"`, `File::WRONLY`), append
    /// (`"a"`, `File::WRONLY | File::APPEND`), and exclusive creation (`"wx"`,
    /// `File::WRONLY | File::EXCL`). Because OpenDAL targets object storage backends
    /// without partial in-place updates or POSIX mode bits, plain `File::WRONLY`
    /// overwrites the full object and `perm` is parsed only for Ruby signature
    /// compatibility. Read-write modes (`"r+"`, `"w+"`, `"a+"`, `File::RDWR`) raise
    /// `ArgumentError` because OpenDAL exposes separate reader and writer handles.
    /// @param path [String] file path
    /// @param mode [String, Integer] operation mode, e.g., `"r"`, `"w"`, `"a"`, `"rb"`, or `File::WRONLY | File::APPEND`.
    /// @raise [ArgumentError] invalid mode, or when a read-write mode is requested
    /// @return [OpenDal::IO, Object]
    fn open(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<Value, Error> {
        let args = scan_args::<(String,), (Option<Value>, Option<Value>), (), (), RHash, ()>(args)?;
        let (path,) = args.required;
        let (option_mode, option_permission) = args.optional;
        let kwargs = args.keywords;

        // Ruby handles Qnil safely (will not assign to Qnil)
        let mode = option_mode.unwrap_or(ruby.str_new("r").as_value());
        let permission = option_permission.unwrap_or(ruby.qnil().as_value());

        let operator = rb_self.blocking_op.clone();
        let io = Io::new(ruby, operator, path, mode, permission, kwargs)?;
        let io_val = ruby.obj_wrap(io);

        if !ruby.block_given() {
            return Ok(io_val.as_value());
        }

        let block_result: Result<Value, Error> = ruby.yield_value(io_val);
        match block_result {
            Ok(val) => {
                io_val.close_stream(ruby)?;
                Ok(val)
            }
            Err(err) if matches!(err.error_type(), ErrorType::Jump(_)) => {
                // Non-local jumps such as `break` or `return` still commit the stream
                // and surface any close error before resuming the jump.
                io_val.close_stream(ruby)?;
                Err(err)
            }
            Err(err) => {
                // Drop uncommitted writes without calling `close` or backend `abort`
                // so a failing block does not publish partial data.
                io_val.discard_stream();
                Err(err)
            }
        }
    }

    /// @yard
    /// @def list(limit: nil, start_after: nil, recursive: nil)
    /// Lists the directory.
    /// @param limit [usize, nil] per-request max results
    /// @param start_after [String, nil] the specified key to start listing from.
    /// @param recursive [Boolean, nil] lists the directory recursively.
    /// @return [Lister]
    pub fn list(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<Lister, Error> {
        let args = scan_args::<(String,), (), (), (), _, ()>(args)?;
        let (path,) = args.required;
        let kwargs = get_kwargs::<
            _,
            (),
            (
                Option<Option<usize>>,
                Option<Option<String>>,
                Option<Option<bool>>,
            ),
            (),
        >(args.keywords, &[], &["limit", "start_after", "recursive"])?;
        let (limit, start_after, recursive) = kwargs.optional;

        let lister = rb_self
            .blocking_op
            .lister_options(&path, {
                let mut options = ocore::options::ListOptions::default();
                options.limit = limit.flatten();
                options.start_after = start_after.flatten();
                options.recursive = recursive.flatten().unwrap_or(false);
                options
            })
            .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))?;

        Ok(Lister::new(lister))
    }

    /// @yard
    /// @def info
    /// Gets meta information of the underlying accessor.
    /// @return [OperatorInfo]
    fn info(&self) -> Result<OperatorInfo, Error> {
        Ok(OperatorInfo(self.blocking_op.info()))
    }

    /// @yard
    /// @def presign_read(path, expire, offset: nil, size: nil, version: nil, if_match: nil, if_none_match: nil, if_version_match: nil, if_version_not_match: nil, if_modified_since: nil, if_unmodified_since: nil, override_content_type: nil, override_cache_control: nil, override_content_disposition: nil)
    /// Creates a presigned request for reading an object.
    ///
    /// Send the returned request's `http_method`, `uri`, and `headers` with an
    /// HTTP client. Requires the service to support `capability.presign_read`.
    /// Response header overrides are best effort: a service may ignore a
    /// requested override or reject signing if adding it would invalidate the
    /// protocol signature.
    /// @param path [String] Object path.
    /// @param expire [Numeric] Request lifetime in seconds.
    /// @param offset [Integer, nil] Starting byte offset.
    /// @param size [Integer, nil] Number of bytes to read.
    /// @param version [String, nil] Object version to read.
    /// @param if_match [String, nil] Read only when the object matches this ETag.
    /// @param if_none_match [String, nil] Read only when the object does not match this ETag.
    /// @param if_version_match [String, nil] Read only when the object matches this version.
    /// @param if_version_not_match [String, nil] Read only when the object does not match this version.
    /// @param if_modified_since [Time, nil] Read only when modified after this time.
    /// @param if_unmodified_since [Time, nil] Read only when not modified after this time.
    /// @param override_content_type [String, nil] Best-effort `Content-Type` response header override.
    /// @param override_cache_control [String, nil] Best-effort `Cache-Control` response header override.
    /// @param override_content_disposition [String, nil] Best-effort `Content-Disposition` response header override.
    /// @return [PresignedRequest]
    fn presign_read(
        ruby: &Ruby,
        rb_self: &Self,
        args: &[Value],
    ) -> Result<PresignedRequest, Error> {
        let args = scan_args::<(String, Value), (), (), (), RHash, ()>(args)?;
        let (path, expire) = args.required;
        let expire = parse_expire(ruby, expire)?;

        let mut offset: Option<u64> = None;
        let mut size: Option<u64> = None;
        let mut options = ocore::options::ReadOptions::default();

        args.keywords.foreach(|key: Value, val: Value| {
            let Some(sym) = Symbol::from_value(key) else {
                return Err(Error::new(
                    ruby.exception_arg_error(),
                    format!("unknown keyword: {}", key.inspect()),
                ));
            };
            let name = sym.name()?;
            match name.as_ref() {
                "offset" => {
                    if !val.is_nil() {
                        offset = Some(parse_u64_option(ruby, val, "offset")?);
                    }
                }
                "size" => {
                    if !val.is_nil() {
                        size = Some(parse_u64_option(ruby, val, "size")?);
                    }
                }
                "version" => options.version = Option::<String>::try_convert(val)?,
                "if_match" => options.if_match = Option::<String>::try_convert(val)?,
                "if_none_match" => options.if_none_match = Option::<String>::try_convert(val)?,
                "if_version_match" => {
                    options.if_version_match = Option::<String>::try_convert(val)?;
                }
                "if_version_not_match" => {
                    options.if_version_not_match = Option::<String>::try_convert(val)?;
                }
                "if_modified_since" => {
                    options.if_modified_since = if val.is_nil() {
                        None
                    } else {
                        Some(parse_timestamp(ruby, val)?)
                    };
                }
                "if_unmodified_since" => {
                    options.if_unmodified_since = if val.is_nil() {
                        None
                    } else {
                        Some(parse_timestamp(ruby, val)?)
                    };
                }
                "override_content_type" => {
                    options.override_content_type = Option::<String>::try_convert(val)?;
                }
                "override_cache_control" => {
                    options.override_cache_control = Option::<String>::try_convert(val)?;
                }
                "override_content_disposition" => {
                    options.override_content_disposition = Option::<String>::try_convert(val)?;
                }
                unknown => {
                    return Err(Error::new(
                        ruby.exception_arg_error(),
                        format!("unknown keyword: :{unknown}"),
                    ));
                }
            }
            Ok(ForEach::Continue)
        })?;

        if offset.is_some() || size.is_some() {
            let range = ocore::BytesRange::new(offset.unwrap_or(0), size);
            // Core renders zero-size and overflowing bounded ranges as an empty
            // header, which would otherwise sign a full-object read.
            if range.size().is_some() && range.to_header().is_empty() {
                return Err(Error::new(
                    ruby.exception_arg_error(),
                    "offset and size must form a valid HTTP byte range",
                ));
            }
            options.range = range;
        }

        let req = rb_self
            .blocking_op
            .presign_read_options(&path, expire, options)
            .map_err(|err| format_magnus_error(ruby, err))?;
        PresignedRequest::try_new(ruby, req)
    }

    /// @yard
    /// @def presign_write(path, expire, content_type: nil, content_disposition: nil, content_encoding: nil, content_language: nil, cache_control: nil, user_metadata: nil, if_match: nil, if_none_match: nil, if_version_match: nil, if_version_not_match: nil, if_not_exists: nil)
    /// Creates a presigned request for writing an object.
    ///
    /// Send the returned request's `http_method`, `uri`, and `headers` along
    /// with the upload body. Requires the service to support
    /// `capability.presign_write`.
    /// @param path [String] Object path.
    /// @param expire [Numeric] Request lifetime in seconds.
    /// @param content_type [String, nil] `Content-Type` header for the upload.
    /// @param content_disposition [String, nil] `Content-Disposition` header for the upload.
    /// @param content_encoding [String, nil] `Content-Encoding` header for the upload.
    /// @param content_language [String, nil] `Content-Language` header for the upload.
    /// @param cache_control [String, nil] `Cache-Control` header for the upload.
    /// @param user_metadata [Hash{String => String}, nil] Custom user metadata to attach.
    /// @param if_match [String, nil] Write only when the object matches this ETag.
    /// @param if_none_match [String, nil] Write only when the object does not match this ETag.
    /// @param if_version_match [String, nil] Write only when the object matches this version.
    /// @param if_version_not_match [String, nil] Write only when the object does not match this version.
    /// @param if_not_exists [Boolean, nil] Write only when no object exists at the path.
    /// @return [PresignedRequest]
    fn presign_write(
        ruby: &Ruby,
        rb_self: &Self,
        args: &[Value],
    ) -> Result<PresignedRequest, Error> {
        let args = scan_args::<(String, Value), (), (), (), RHash, ()>(args)?;
        let (path, expire) = args.required;
        let expire = parse_expire(ruby, expire)?;

        let mut options = ocore::options::WriteOptions::default();

        args.keywords.foreach(|key: Value, val: Value| {
            let Some(sym) = Symbol::from_value(key) else {
                return Err(Error::new(
                    ruby.exception_arg_error(),
                    format!("unknown keyword: {}", key.inspect()),
                ));
            };
            let name = sym.name()?;
            match name.as_ref() {
                "content_type" => options.content_type = Option::<String>::try_convert(val)?,
                "content_disposition" => {
                    options.content_disposition = Option::<String>::try_convert(val)?;
                }
                "content_encoding" => {
                    options.content_encoding = Option::<String>::try_convert(val)?;
                }
                "content_language" => {
                    options.content_language = Option::<String>::try_convert(val)?;
                }
                "cache_control" => options.cache_control = Option::<String>::try_convert(val)?,
                "user_metadata" => {
                    options.user_metadata = Option::<HashMap<String, String>>::try_convert(val)?;
                }
                "if_match" => options.if_match = Option::<String>::try_convert(val)?,
                "if_none_match" => options.if_none_match = Option::<String>::try_convert(val)?,
                "if_version_match" => {
                    options.if_version_match = Option::<String>::try_convert(val)?;
                }
                "if_version_not_match" => {
                    options.if_version_not_match = Option::<String>::try_convert(val)?;
                }
                "if_not_exists" => {
                    options.if_not_exists = if val.is_nil() {
                        false
                    } else {
                        parse_strict_bool(ruby, val, "if_not_exists")?
                    };
                }
                unknown => {
                    return Err(Error::new(
                        ruby.exception_arg_error(),
                        format!("unknown keyword: :{unknown}"),
                    ));
                }
            }
            Ok(ForEach::Continue)
        })?;

        let req = rb_self
            .blocking_op
            .presign_write_options(&path, expire, options)
            .map_err(|err| format_magnus_error(ruby, err))?;
        PresignedRequest::try_new(ruby, req)
    }

    /// @yard
    /// @def presign_stat(path, expire, version: nil, if_match: nil, if_none_match: nil, if_version_match: nil, if_version_not_match: nil, if_modified_since: nil, if_unmodified_since: nil, override_content_type: nil, override_cache_control: nil, override_content_disposition: nil)
    /// Creates a presigned request for retrieving object metadata.
    ///
    /// Send the returned request's `http_method`, `uri`, and `headers` with an
    /// HTTP client. Requires the service to support `capability.presign_stat`.
    /// Response header overrides are best effort: a service may ignore a
    /// requested override or reject signing if adding it would invalidate the
    /// protocol signature.
    /// @param path [String] Object path.
    /// @param expire [Numeric] Request lifetime in seconds.
    /// @param version [String, nil] Object version to stat.
    /// @param if_match [String, nil] Stat only when the object matches this ETag.
    /// @param if_none_match [String, nil] Stat only when the object does not match this ETag.
    /// @param if_version_match [String, nil] Stat only when the object matches this version.
    /// @param if_version_not_match [String, nil] Stat only when the object does not match this version.
    /// @param if_modified_since [Time, nil] Stat only when modified after this time.
    /// @param if_unmodified_since [Time, nil] Stat only when not modified after this time.
    /// @param override_content_type [String, nil] Best-effort `Content-Type` response header override.
    /// @param override_cache_control [String, nil] Best-effort `Cache-Control` response header override.
    /// @param override_content_disposition [String, nil] Best-effort `Content-Disposition` response header override.
    /// @return [PresignedRequest]
    fn presign_stat(
        ruby: &Ruby,
        rb_self: &Self,
        args: &[Value],
    ) -> Result<PresignedRequest, Error> {
        let args = scan_args::<(String, Value), (), (), (), RHash, ()>(args)?;
        let (path, expire) = args.required;
        let expire = parse_expire(ruby, expire)?;

        let mut options = ocore::options::StatOptions::default();

        args.keywords.foreach(|key: Value, val: Value| {
            let Some(sym) = Symbol::from_value(key) else {
                return Err(Error::new(
                    ruby.exception_arg_error(),
                    format!("unknown keyword: {}", key.inspect()),
                ));
            };
            let name = sym.name()?;
            match name.as_ref() {
                "version" => options.version = Option::<String>::try_convert(val)?,
                "if_match" => options.if_match = Option::<String>::try_convert(val)?,
                "if_none_match" => options.if_none_match = Option::<String>::try_convert(val)?,
                "if_version_match" => {
                    options.if_version_match = Option::<String>::try_convert(val)?;
                }
                "if_version_not_match" => {
                    options.if_version_not_match = Option::<String>::try_convert(val)?;
                }
                "if_modified_since" => {
                    options.if_modified_since = if val.is_nil() {
                        None
                    } else {
                        Some(parse_timestamp(ruby, val)?)
                    };
                }
                "if_unmodified_since" => {
                    options.if_unmodified_since = if val.is_nil() {
                        None
                    } else {
                        Some(parse_timestamp(ruby, val)?)
                    };
                }
                "override_content_type" => {
                    options.override_content_type = Option::<String>::try_convert(val)?;
                }
                "override_cache_control" => {
                    options.override_cache_control = Option::<String>::try_convert(val)?;
                }
                "override_content_disposition" => {
                    options.override_content_disposition = Option::<String>::try_convert(val)?;
                }
                unknown => {
                    return Err(Error::new(
                        ruby.exception_arg_error(),
                        format!("unknown keyword: :{unknown}"),
                    ));
                }
            }
            Ok(ForEach::Continue)
        })?;

        let req = rb_self
            .blocking_op
            .presign_stat_options(&path, expire, options)
            .map_err(|err| format_magnus_error(ruby, err))?;
        PresignedRequest::try_new(ruby, req)
    }

    /// @yard
    /// @def presign_delete(path, expire, version: nil, if_match: nil, if_none_match: nil, if_version_match: nil, if_version_not_match: nil)
    /// Creates a presigned request for deleting an object.
    ///
    /// Send the returned request's `http_method`, `uri`, and `headers` with an
    /// HTTP client. Requires the service to support `capability.presign_delete`.
    /// @param path [String] Object path.
    /// @param expire [Numeric] Request lifetime in seconds.
    /// @param version [String, nil] Object version to delete.
    /// @param if_match [String, nil] Delete only when the object matches this ETag.
    /// @param if_none_match [String, nil] Delete only when the object does not match this ETag.
    /// @param if_version_match [String, nil] Delete only when the object matches this version.
    /// @param if_version_not_match [String, nil] Delete only when the object does not match this version.
    /// @return [PresignedRequest]
    fn presign_delete(
        ruby: &Ruby,
        rb_self: &Self,
        args: &[Value],
    ) -> Result<PresignedRequest, Error> {
        let args = scan_args::<(String, Value), (), (), (), RHash, ()>(args)?;
        let (path, expire) = args.required;
        let expire = parse_expire(ruby, expire)?;

        let mut options = ocore::options::DeleteOptions::default();

        args.keywords.foreach(|key: Value, val: Value| {
            let Some(sym) = Symbol::from_value(key) else {
                return Err(Error::new(
                    ruby.exception_arg_error(),
                    format!("unknown keyword: {}", key.inspect()),
                ));
            };
            let name = sym.name()?;
            match name.as_ref() {
                "version" => options.version = Option::<String>::try_convert(val)?,
                "if_match" => options.if_match = Option::<String>::try_convert(val)?,
                "if_none_match" => options.if_none_match = Option::<String>::try_convert(val)?,
                "if_version_match" => {
                    options.if_version_match = Option::<String>::try_convert(val)?;
                }
                "if_version_not_match" => {
                    options.if_version_not_match = Option::<String>::try_convert(val)?;
                }
                unknown => {
                    return Err(Error::new(
                        ruby.exception_arg_error(),
                        format!("unknown keyword: :{unknown}"),
                    ));
                }
            }
            Ok(ForEach::Continue)
        })?;

        let req = rb_self
            .blocking_op
            .presign_delete_options(&path, expire, options)
            .map_err(|err| format_magnus_error(ruby, err))?;
        PresignedRequest::try_new(ruby, req)
    }
}

pub fn include(ruby: &Ruby, gem_module: &RModule) -> Result<(), Error> {
    let class = gem_module.define_class("Operator", ruby.class_object())?;
    class.define_singleton_method("new", function!(Operator::new, 2))?;
    class.define_method("read", method!(Operator::read, 1))?;
    class.define_method("write", method!(Operator::write, 2))?;
    class.define_method("stat", method!(Operator::stat, 1))?;
    class.define_method("capability", method!(Operator::capability, 0))?;
    class.define_method("hints", method!(Operator::hints, 0))?;
    class.define_method("create_dir", method!(Operator::create_dir, 1))?;
    class.define_method("delete", method!(Operator::delete, -1))?;
    class.define_method("exist?", method!(Operator::exists, 1))?;
    class.define_method("rename", method!(Operator::rename, 2))?;
    class.define_method("copy", method!(Operator::copy, 2))?;
    class.define_method("open", method!(Operator::open, -1))?;
    class.define_method("list", method!(Operator::list, -1))?;
    class.define_method("info", method!(Operator::info, 0))?;
    class.define_method("presign_read", method!(Operator::presign_read, -1))?;
    class.define_method("presign_write", method!(Operator::presign_write, -1))?;
    class.define_method("presign_stat", method!(Operator::presign_stat, -1))?;
    class.define_method("presign_delete", method!(Operator::presign_delete, -1))?;

    Ok(())
}
