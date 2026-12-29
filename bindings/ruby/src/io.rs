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

use std::cell::RefCell;
use std::io::BufRead;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;

use magnus::Error;
use magnus::ExceptionClass;
use magnus::Integer;
use magnus::RHash;
use magnus::RModule;
use magnus::RString;
use magnus::Symbol;
use magnus::TryConvert;
use magnus::Value;
use magnus::encoding::Encoding;
use magnus::encoding::EncodingCapable;
use magnus::encoding::Index as EncIndex;
use magnus::encoding::MbcLen;
use magnus::encoding::RbEncoding;
use magnus::io::FMode;
use magnus::method;
use magnus::prelude::*;
// TODO(magnus 0.10): remove `AsRawValue` / `FromRawValue` imports once `Ruby::gv_get`,
// `Ruby::gv_set`, `Ruby::lastline_get`, and `Ruby::lastline_set` are released.
use magnus::rb_sys::AsRawValue;
use magnus::rb_sys::FromRawValue;
use magnus::scan_args::get_kwargs;
use magnus::scan_args::scan_args;
use magnus::typed_data::Obj;
use magnus::value::LazyId;

use crate::*;

static CHOMP: LazyId = LazyId::new("chomp");
static TO_STR: LazyId = LazyId::new("to_str");
static TO_INT: LazyId = LazyId::new("to_int");
static EINVAL: LazyId = LazyId::new("EINVAL");
static SET: LazyId = LazyId::new("SET");
static CUR: LazyId = LazyId::new("CUR");
static END: LazyId = LazyId::new("END");
static MODE: LazyId = LazyId::new("mode");

static UNSUPPORTED_ENCODING_OPTION_KEYS: [LazyId; 12] = [
    LazyId::new("external_encoding"),
    LazyId::new("internal_encoding"),
    LazyId::new("encoding"),
    LazyId::new("invalid"),
    LazyId::new("undef"),
    LazyId::new("replace"),
    LazyId::new("fallback"),
    LazyId::new("xml"),
    LazyId::new("cr_newline"),
    LazyId::new("crlf_newline"),
    LazyId::new("universal_newline"),
    LazyId::new("newline"),
];

// `Io` is the rust implementation for `OpenDal::IO`. `Io` follows Ruby's `IO` semantics
// (default encodings and globals) on top of OpenDAL's byte streams.
//
// `Io` is unidirectional (either `Reader` or `Writer`).
// TODO: add explicit `:ENCODING` modes, `set_encoding`, `set_encoding_by_bom`, and
// persistent streaming `Encoding::Converter` transcoding/conversion options in a follow-up.
//
/// @yard
/// `OpenDal::IO` implements a Ruby `IO`-compatible interface on top of OpenDAL storage streams.
///
/// You can't create an instance of `OpenDal::IO` except using {OpenDal::Operator#open}.
///
/// Default behavior follows Ruby's `IO` conventions rather than raw OpenDAL byte operations:
/// - Readers opened in text mode (`"r"`) tag returned strings with `Encoding.default_external`;
///   use `"rb"` or {#binmode} for raw `ASCII-8BIT` bytes.
/// - Writers opened in text mode (`"w"`, `"a"`, `"wx"`) or binary mode (`"wb"`, `"ab"`, `"wbx"`)
///   write string bytes directly without transcoding.
/// - Explicit `:ENCODING` modes and encoding conversion options are currently rejected with
///   `ArgumentError` until streaming transcoding is implemented.
/// - Line and print operations honor Ruby's IO globals (`$/`, `$.`, `$_`, `$,`, `$\`).
///
/// Differences from Ruby's `IO` and why:
/// - **Unidirectional streams**: OpenDAL exposes separate `Reader` and `Writer` handles rather than bidirectional descriptors, so read-write modes (`r+`, `w+`, `a+`) raise `ArgumentError`.
/// - **Sequential full-object writes**: Object storage backends do not support random in-place updates, so write streams do not support {#seek} or {#tell} (append mode would also require an extra `stat` RPC to report a position) and plain write modes overwrite the entire object unless opened in append mode.
/// - **No implicit host-OS newline translation**: Objects are shared across platforms, so text mode never silently rewrites `\n` <-> `\r\n` on Windows.
/// - **Commit on {#close}**: Many OpenDAL backends only publish objects on completion, so write visibility before {#close} is backend-dependent; always call {#close} (or pass a block to {OpenDal::Operator#open}) to commit data and observe close errors.
/// - **No OS/FD or durability methods**: OpenDAL streams have no OS file descriptor, terminal, non-blocking readiness, or `fsync` guarantee, so methods like `fileno`, `fsync`, `read_nonblock`, and `pwrite` are omitted.
#[magnus::wrap(class = "OpenDal::IO", free_immediately, size)]
pub struct Io(RefCell<IoHandle>);

enum FileState {
    Reader(Box<ocore::blocking::StdReader>),
    Writer(Box<ocore::blocking::Writer>),
    Closed,
}

struct IoHandle {
    state: FileState,
    fmode: FMode,
    path: String,
    /// LIFO pushback buffer for `ungetbyte` and `ungetc`.
    /// Bytes are stored in reverse order so the next byte to consume is `pushback.pop()`.
    pushback: Vec<u8>,
    lineno: i64,
}

pub fn format_io_error(ruby: &Ruby, err: std::io::Error) -> Error {
    Error::new(ruby.exception_runtime_error(), err.to_string())
}

fn closed_stream_error(ruby: &Ruby) -> Error {
    Error::new(ruby.exception_io_error(), "closed stream")
}

fn not_readable_error(ruby: &Ruby) -> Error {
    Error::new(ruby.exception_io_error(), "not opened for reading")
}

fn eof_error(ruby: &Ruby) -> Error {
    Error::new(ruby.exception_eof_error(), "end of file reached")
}

// TODO(magnus 0.10): replace `rb_sys::rb_gv_get` with `Ruby::gv_get` once released.
fn get_global_var(name: &std::ffi::CStr) -> Value {
    // SAFETY: called on the Ruby thread during a Ruby method invocation; `rb_gv_get`
    // returns a valid Ruby `VALUE` (or `Qnil`).
    unsafe { Value::from_raw(rb_sys::rb_gv_get(name.as_ptr())) }
}

// TODO(magnus 0.10): replace `rb_sys::rb_gv_set` with `Ruby::gv_set` once released.
fn set_global_lineno(lineno: i64) {
    // SAFETY: called on the Ruby thread during a Ruby method invocation; updates `$.`
    // (`$INPUT_LINE_NUMBER`) to match Ruby `IO#lineno`.
    unsafe {
        rb_sys::rb_gv_set(c"$.".as_ptr(), rb_sys::rb_ll2inum(lineno));
    }
}

// TODO(magnus 0.10): replace `rb_sys::rb_lastline_get` with `Ruby::lastline_get` once released.
fn get_lastline() -> Value {
    // SAFETY: called directly from a C-implemented Ruby method (`print`) on the Ruby
    // thread so `rb_lastline_get` reads the caller's frame-local `$_`.
    unsafe { Value::from_raw(rb_sys::rb_lastline_get()) }
}

// TODO(magnus 0.10): replace `rb_sys::rb_lastline_set` with `Ruby::lastline_set` once released.
fn set_lastline(val: Value) {
    // SAFETY: called directly from a C-implemented Ruby method (`gets` / `readline`)
    // on the Ruby thread so `rb_lastline_set` updates the caller's frame-local `$_`.
    unsafe {
        rb_sys::rb_lastline_set(val.as_raw());
    }
}

/// Parses Ruby `IO#gets` / `IO#readline` arguments:
/// `([sep][, limit][, chomp: false])` where a single `Integer` is treated as `limit` with `sep = $/`.
fn parse_gets_args(
    ruby: &Ruby,
    args: &[Value],
) -> Result<(Option<RString>, Option<i64>, bool), Error> {
    let parsed = scan_args::<(), (Option<Value>, Option<Value>), (), (), RHash, ()>(args)?;
    let (arg0, arg1) = parsed.optional;
    let kw = get_kwargs::<_, (), (Option<Value>,), ()>(parsed.keywords, &[], &[*CHOMP])?;
    let chomp = kw.optional.0.is_some_and(|v| v.to_bool());

    let default_sep = || -> Result<Option<RString>, Error> {
        let rs = get_global_var(c"$/");
        if rs.is_nil() {
            Ok(None)
        } else {
            Ok(Some(RString::try_convert(rs)?))
        }
    };

    let to_sep = |v: Value| -> Result<Option<RString>, Error> {
        if v.is_nil() {
            Ok(None)
        } else {
            Ok(Some(RString::try_convert(v)?))
        }
    };

    let to_limit = |v: Value| -> Result<Option<i64>, Error> {
        if v.is_nil() {
            Ok(None)
        } else {
            Ok(Some(Integer::try_convert(v)?.to_i64()?))
        }
    };

    match (arg0, arg1) {
        (None, None) => Ok((default_sep()?, None, chomp)),
        (Some(a), None) => {
            if a.is_nil() {
                Ok((None, None, chomp))
            } else if let Some(i) = Integer::from_value(a) {
                Ok((default_sep()?, Some(i.to_i64()?), chomp))
            } else if let Some(s) = RString::from_value(a) {
                Ok((Some(s), None, chomp))
            } else if let Some(s) = a
                .check_funcall::<_, _, Option<RString>>(*TO_STR, ())
                .transpose()?
                .flatten()
            {
                Ok((Some(s), None, chomp))
            } else if let Some(i) = a
                .check_funcall::<_, _, Option<Integer>>(*TO_INT, ())
                .transpose()?
                .flatten()
            {
                Ok((default_sep()?, Some(i.to_i64()?), chomp))
            } else {
                Err(Error::new(
                    ruby.exception_type_error(),
                    format!("no implicit conversion of {} into String", a.class()),
                ))
            }
        }
        (Some(a), Some(b)) => Ok((to_sep(a)?, to_limit(b)?, chomp)),
        (None, Some(_)) => unreachable!(),
    }
}

impl IoHandle {
    fn reader_mut(&mut self, ruby: &Ruby) -> Result<&mut ocore::blocking::StdReader, Error> {
        match &mut self.state {
            FileState::Reader(reader) => Ok(reader),
            FileState::Writer(_) => Err(not_readable_error(ruby)),
            FileState::Closed => Err(closed_stream_error(ruby)),
        }
    }

    /// Resolves the effective read encoding following Ruby `IO` rules:
    /// `ASCII-8BIT` in binary mode, otherwise `Encoding.default_external`.
    fn read_encindex(&self, ruby: &Ruby) -> EncIndex {
        if self.fmode.contains(FMode::BINARY_MODE) {
            ruby.ascii8bit_encindex()
        } else {
            ruby.default_external_encoding().into()
        }
    }

    fn pushback_bytes(&mut self, bytes: &[u8]) {
        self.pushback.extend(bytes.iter().rev().copied());
    }

    fn read_next_byte(&mut self, ruby: &Ruby) -> Result<Option<u8>, Error> {
        if let Some(b) = self.pushback.pop() {
            return Ok(Some(b));
        }
        let reader = self.reader_mut(ruby)?;
        let mut buf = [0u8; 1];
        let n = reader
            .read(&mut buf)
            .map_err(|err| format_io_error(ruby, err))?;
        if n == 0 { Ok(None) } else { Ok(Some(buf[0])) }
    }

    fn read_unit(&mut self, ruby: &Ruby, unit_len: usize) -> Result<Option<Vec<u8>>, Error> {
        let mut u = Vec::with_capacity(unit_len);
        for _ in 0..unit_len {
            match self.read_next_byte(ruby)? {
                Some(b) => u.push(b),
                None => break,
            }
        }
        if u.is_empty() { Ok(None) } else { Ok(Some(u)) }
    }

    /// Reads up to `max` bytes from `pushback` then `reader`.
    fn read_exact_up_to(&mut self, ruby: &Ruby, max: u64, out: &mut Vec<u8>) -> Result<(), Error> {
        let from_pb = (max as usize).min(self.pushback.len());
        for _ in 0..from_pb {
            if let Some(b) = self.pushback.pop() {
                out.push(b);
            }
        }
        let remaining = max - (from_pb as u64);
        if remaining > 0 {
            let reader = self.reader_mut(ruby)?;
            reader
                .by_ref()
                .take(remaining)
                .read_to_end(out)
                .map_err(|err| format_io_error(ruby, err))?;
        }
        Ok(())
    }

    /// Reads all remaining bytes from `pushback` then `reader`.
    fn read_all_bytes(&mut self, ruby: &Ruby, out: &mut Vec<u8>) -> Result<(), Error> {
        while let Some(b) = self.pushback.pop() {
            out.push(b);
        }
        let reader = self.reader_mut(ruby)?;
        reader
            .read_to_end(out)
            .map_err(|err| format_io_error(ruby, err))?;
        Ok(())
    }

    /// Finishes any partial multi-byte character at the tail of `buf` so a byte
    /// limit does not split a character in a multi-byte encoding.
    fn finish_multibyte_char(
        &mut self,
        ruby: &Ruby,
        enc: &RbEncoding,
        buf: &mut Vec<u8>,
    ) -> Result<(), Error> {
        let max_len = enc.mbmaxlen();
        if max_len <= 1 || buf.is_empty() {
            return Ok(());
        }
        // Walk from the beginning of `buf` to find the last character boundary.
        let mut offset = 0;
        while offset < buf.len() {
            match enc.precise_mbclen(&buf[offset..]) {
                MbcLen::CharFound(len) => offset += len,
                MbcLen::Invalid => offset += enc.mbminlen().min(buf.len() - offset),
                MbcLen::NeedMore(_) => break,
            }
        }
        // Read bytes until the trailing character completes, becomes invalid, or hits EOF.
        while offset < buf.len() && (buf.len() - offset) < max_len {
            match enc.precise_mbclen(&buf[offset..]) {
                MbcLen::NeedMore(_) => match self.read_next_byte(ruby)? {
                    Some(b) => buf.push(b),
                    None => break,
                },
                MbcLen::CharFound(_) | MbcLen::Invalid => break,
            }
        }
        Ok(())
    }
}

impl Io {
    /// Creates a new `OpenDal::IO` object in Ruby.
    ///
    /// See [`Operator::open`] for more information.
    pub fn new(
        ruby: &Ruby,
        operator: ocore::blocking::Operator,
        path: String,
        mut mode: Value,
        mut permission: Value,
        kwargs: RHash,
    ) -> Result<Self, Error> {
        let (_open_flags, fmode, encoding) =
            ruby.io_extract_modeenc(&mut mode, &mut permission, &kwargs)?;

        // `OpenDal::IO` is unidirectional, so read-write modes (`r+`, `w+`,
        // `a+`) have no valid mapping: silently dropping either half could
        // lose data or break reads. Reject them explicitly.
        if fmode.contains(FMode::READ) && fmode.contains(FMode::WRITE) {
            return Err(Error::new(
                ruby.exception_arg_error(),
                "Invalid mode: read-write modes are not supported",
            ));
        }

        // Reject explicit `:ENCODING` modes, encoding/conversion kwargs, and
        // implicit `Encoding.default_internal` transcoding until a persistent
        // streaming `Encoding::Converter` is implemented. Without streaming
        // converter state, stateful encodings (such as `w:UTF-16` BOM emission)
        // and multi-call decorators would silently corrupt output.
        // TODO: support explicit `:ENCODING` modes and streaming transcoding.
        let has_mode_encoding = RString::from_value(mode)
            .is_some_and(|s| s.to_bytes().contains(&b':'))
            || kwargs
                .get(*MODE)
                .and_then(RString::from_value)
                .is_some_and(|s| s.to_bytes().contains(&b':'));
        let has_encoding_kwarg = !kwargs.is_empty()
            && UNSUPPORTED_ENCODING_OPTION_KEYS
                .iter()
                .any(|key| kwargs.get(**key).is_some_and(|v| !v.is_nil()));
        let binary_idx = ruby.ascii8bit_encindex();
        let default_ext_idx = EncIndex::from(ruby.default_external_encoding());
        let needs_transcoding = match (encoding.external, encoding.internal) {
            (Some(ext), Some(int)) => EncIndex::from(ext) != EncIndex::from(int),
            (None, Some(enc)) => {
                let enc_idx = EncIndex::from(enc);
                !(fmode.contains(FMode::BINARY_MODE) && enc_idx == binary_idx)
                    && enc_idx != default_ext_idx
            }
            (Some(_), None) => true,
            (None, None) => false,
        };
        if has_mode_encoding
            || has_encoding_kwarg
            || fmode.contains(FMode::BOM_ENCODING)
            || fmode.contains(FMode::EXTERNAL_ENCODING)
            || needs_transcoding
            || encoding.flags != 0
            || encoding.options.is_some()
        {
            return Err(Error::new(
                ruby.exception_arg_error(),
                "Explicit encoding modes and encoding conversion options are not supported yet; use default text modes (r/w) or binary modes (rb/wb)",
            ));
        }

        let state =
            // Create reader if mode supports reading
            if fmode.contains(FMode::READ) {
                FileState::Reader(Box::new(
                    operator
                        .reader(&path)
                        .map_err(|err| format_magnus_error(ruby, err))?
                        .into_std_read(..)
                        .map_err(|err| format_magnus_error(ruby, err))?,
                ))
            } else if fmode.contains(FMode::WRITE) {
                // Honor the mode's open flags instead of always truncating:
                // `a` appends and `x` fails when the file already exists. Both
                // return an `Unsupported` error on services without the
                // capability instead of silently overwriting data.
                //
                // Hold `ocore::blocking::Writer` directly rather than `StdWriter` so
                // dropping an unclosed writer does not implicitly commit partial data.
                FileState::Writer(Box::new(
                    operator
                        .writer_options(&path, {
                            let mut options = ocore::options::WriteOptions::default();
                            options.append = fmode.contains(FMode::APPEND);
                            options.if_not_exists = fmode.contains(FMode::EXCLUSIVE);
                            options
                        })
                        .map_err(|err| format_magnus_error(ruby, err))?,
                ))
            } else {
                return Err(Error::new(
                    ruby.exception_arg_error(),
                    "Invalid mode: must open for reading or writing",
                ));
            };

        let handle = IoHandle {
            state,
            fmode,
            path,
            pushback: Vec::new(),
            lineno: 0,
        };

        Ok(Self(RefCell::new(handle)))
    }

    pub(crate) fn close_stream(&self, ruby: &Ruby) -> Result<(), Error> {
        let mut handle = self.0.borrow_mut();
        if let FileState::Writer(writer) = &mut handle.state {
            writer
                .close()
                .map_err(|err| format_magnus_error(ruby, err))?;
        }
        handle.pushback.clear();
        handle.state = FileState::Closed;
        Ok(())
    }

    /// Marks the stream closed and drops any uncommitted writer without calling
    /// `close` or backend `abort`, used when an `Operator#open` block raises.
    pub(crate) fn discard_stream(&self) {
        let mut handle = self.0.borrow_mut();
        handle.pushback.clear();
        handle.state = FileState::Closed;
    }

    /// @yard
    /// @def binmode
    /// Enables binary mode for the stream so subsequent reads use `ASCII-8BIT`.
    ///
    /// Returns `nil` instead of `self` (unlike Ruby's `IO#binmode`) to preserve
    /// backwards compatibility with existing `OpenDal::IO` callers.
    /// @return [nil]
    /// @raise [IOError] when operate on a closed stream
    fn binary_mode(ruby: &Ruby, rb_self: &Self) -> Result<(), Error> {
        let mut handle = rb_self.0.borrow_mut();
        if let FileState::Closed = handle.state {
            return Err(closed_stream_error(ruby));
        }
        handle.fmode = FMode::new(handle.fmode.bits() | FMode::BINARY_MODE);
        Ok(())
    }

    /// @yard
    /// @def binmode?
    /// Returns if the stream is on binary mode.
    /// @return [Boolean]
    /// @raise [IOError] when operate on a closed stream
    fn is_binary_mode(ruby: &Ruby, rb_self: &Self) -> Result<bool, Error> {
        let handle = rb_self.0.borrow();
        if let FileState::Closed = handle.state {
            return Err(closed_stream_error(ruby));
        }
        Ok(handle.fmode.contains(FMode::BINARY_MODE))
    }

    /// @yard
    /// @def close
    /// Close streams.
    /// @return [nil]
    fn close(ruby: &Ruby, rb_self: &Self) -> Result<(), Error> {
        rb_self.close_stream(ruby)
    }

    /// @yard
    /// @def close_read
    /// Closes the read stream.
    ///
    /// Acts as a no-op on write-only streams instead of raising `IOError` (unlike Ruby's
    /// `IO#close_read`) because `OpenDal::IO` is unidirectional and callers may close
    /// read/write halves defensively without inspecting the open mode.
    /// @return [nil]
    fn close_read(&self) -> Result<(), Error> {
        let mut handle = self.0.borrow_mut();
        if let FileState::Reader(_) = &handle.state {
            handle.pushback.clear();
            handle.state = FileState::Closed;
        }
        Ok(())
    }

    /// @yard
    /// @def close_write
    /// Closes the write stream.
    ///
    /// Acts as a no-op on read-only streams instead of raising `IOError` (unlike Ruby's
    /// `IO#close_write`) because `OpenDal::IO` is unidirectional and callers may close
    /// read/write halves defensively without inspecting the open mode.
    /// @return [nil]
    fn close_write(ruby: &Ruby, rb_self: &Self) -> Result<(), Error> {
        let mut handle = rb_self.0.borrow_mut();
        if let FileState::Writer(writer) = &mut handle.state {
            writer
                .close()
                .map_err(|err| format_magnus_error(ruby, err))?;
            handle.state = FileState::Closed;
        }
        Ok(())
    }

    /// @yard
    /// @def closed?
    /// Returns if streams are closed.
    /// @return [Boolean]
    fn is_closed(&self) -> Result<bool, Error> {
        let handle = self.0.borrow();
        Ok(matches!(handle.state, FileState::Closed))
    }

    /// @yard
    /// @def closed_read?
    /// Returns if the read stream is closed.
    /// @return [Boolean]
    fn is_closed_read(&self) -> Result<bool, Error> {
        let handle = self.0.borrow();
        Ok(!matches!(handle.state, FileState::Reader(_)))
    }

    /// @yard
    /// @def closed_write?
    /// Returns if the write stream is closed.
    /// @return [Boolean]
    fn is_closed_write(&self) -> Result<bool, Error> {
        let handle = self.0.borrow();
        Ok(!matches!(handle.state, FileState::Writer(_)))
    }

    /// @yard
    /// @def flush
    /// Validates the stream is open and returns `self`.
    ///
    /// Writes are passed directly to OpenDAL's `Writer` without a separate Ruby-side
    /// buffer, and flushing does not guarantee visibility to concurrent readers on
    /// backends that publish objects on completion. Always call {#close} (or pass a
    /// block to {OpenDal::Operator#open}) to commit written data and surface close errors.
    /// @return [OpenDal::IO] self
    /// @raise [IOError] when operate on a closed stream
    fn flush(ruby: &Ruby, rb_self: Obj<Self>) -> Result<Obj<Self>, Error> {
        {
            let handle = rb_self.0.borrow();
            if let FileState::Closed = handle.state {
                return Err(closed_stream_error(ruby));
            }
        }
        Ok(rb_self)
    }

    /// @yard
    /// @def sync
    /// Returns the stream's sync flag.
    /// @return [Boolean]
    /// @raise [IOError] when operate on a closed stream
    fn sync(ruby: &Ruby, rb_self: &Self) -> Result<bool, Error> {
        let handle = rb_self.0.borrow();
        if let FileState::Closed = handle.state {
            return Err(closed_stream_error(ruby));
        }
        Ok(handle.fmode.contains(FMode::SYNC))
    }

    /// @yard
    /// @def sync=(flag)
    /// Sets the stream's sync flag.
    ///
    /// Enabling `sync` does not guarantee object visibility before {#close}; callers must
    /// still close the stream to commit written data.
    /// @param flag [Boolean]
    /// @return [Boolean]
    /// @raise [IOError] when operate on a closed stream
    fn set_sync(ruby: &Ruby, rb_self: &Self, flag: Value) -> Result<Value, Error> {
        let mut handle = rb_self.0.borrow_mut();
        if let FileState::Closed = handle.state {
            return Err(closed_stream_error(ruby));
        }
        let bits = if flag.to_bool() {
            handle.fmode.bits() | FMode::SYNC
        } else {
            handle.fmode.bits() & !FMode::SYNC
        };
        handle.fmode = FMode::new(bits);
        Ok(flag)
    }

    /// @yard
    /// @def path
    /// Returns the path used to open this stream.
    /// @return [String]
    fn path(&self) -> String {
        self.0.borrow().path.clone()
    }

    /// @yard
    /// @def isatty
    /// Returns `false` because OpenDAL streams are not connected to a terminal.
    /// @return [Boolean]
    /// @raise [IOError] when operate on a closed stream
    fn is_tty(ruby: &Ruby, rb_self: &Self) -> Result<bool, Error> {
        let handle = rb_self.0.borrow();
        if let FileState::Closed = handle.state {
            return Err(closed_stream_error(ruby));
        }
        Ok(false)
    }

    /// @yard
    /// @def external_encoding
    /// Returns the external `Encoding` of the stream, matching Ruby `IO#external_encoding`.
    ///
    /// For binary streams (`"rb"`, `"wb"`, or after {#binmode}), this returns `Encoding::ASCII_8BIT`.
    /// For text-mode readers (`"r"`), this tracks `Encoding.default_external`. For text-mode
    /// writers (`"w"`, `"a"`, `"wx"`), this returns `nil`.
    /// @return [Encoding, nil]
    fn external_encoding(ruby: &Ruby, rb_self: &Self) -> Option<Encoding> {
        let handle = rb_self.0.borrow();
        if handle.fmode.contains(FMode::BINARY_MODE) {
            return Some(ruby.ascii8bit_encoding().into());
        }
        if handle.fmode.contains(FMode::READ) {
            return Some(ruby.enc_default_external());
        }
        None
    }

    /// @yard
    /// @def internal_encoding
    /// Returns the internal `Encoding` of the stream, or `nil` if none is set.
    ///
    /// Currently always returns `nil` because explicit internal encodings and transcoding
    /// are not supported yet.
    /// @return [Encoding, nil]
    fn internal_encoding(&self) -> Option<Encoding> {
        None
    }

    /// @yard
    /// @def lineno
    /// Returns the current line number for the stream.
    /// @return [Integer]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn lineno(ruby: &Ruby, rb_self: &Self) -> Result<i64, Error> {
        let handle = rb_self.0.borrow();
        match &handle.state {
            FileState::Reader(_) => Ok(handle.lineno),
            FileState::Writer(_) => Err(not_readable_error(ruby)),
            FileState::Closed => Err(closed_stream_error(ruby)),
        }
    }

    /// @yard
    /// @def lineno=(integer)
    /// Manually sets the current line number for the stream.
    /// @param integer [Integer]
    /// @return [Integer]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn set_lineno(ruby: &Ruby, rb_self: &Self, lineno: i64) -> Result<i64, Error> {
        let mut handle = rb_self.0.borrow_mut();
        match &handle.state {
            FileState::Reader(_) => {
                handle.lineno = lineno;
                Ok(lineno)
            }
            FileState::Writer(_) => Err(not_readable_error(ruby)),
            FileState::Closed => Err(closed_stream_error(ruby)),
        }
    }
}

impl Io {
    /// @yard
    /// @def read(size = nil, buffer = nil)
    /// Reads data from the stream.
    ///
    /// When `size` is `nil` or omitted, reads all remaining bytes and tags the returned
    /// string with `Encoding.default_external` in text mode or `ASCII-8BIT` in binary mode.
    /// Returns `""` at end of file.
    ///
    /// When `size` is a positive integer, reads at most `size` bytes as an `ASCII-8BIT`
    /// string and returns `nil` at end of file. When `size` is `0`, returns `""` (or clears
    /// and returns `buffer`) without advancing the stream.
    ///
    /// Non-empty reads append to `buffer` and return a new `String`, and invalid-mode
    /// reads raise `RuntimeError` (rather than replacing/returning `buffer` and raising
    /// `IOError` as in Ruby's `IO#read`) to preserve backwards compatibility with
    /// existing `OpenDal::IO` callers. Zero-length reads clear and return `buffer`, and
    /// EOF clears `buffer`.
    ///
    /// @param size [Integer, nil] Maximum number of bytes to read, or `nil` to read to EOF.
    /// @param buffer [String, nil] Optional mutable output buffer.
    /// @return [String, nil]
    /// @raise [ArgumentError] when `size` is negative
    /// @raise [FrozenError] when `buffer` is frozen
    /// @raise [RuntimeError] when operate on a closed or write-only stream, or on storage failure
    fn read(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<Option<RString>, Error> {
        let args = scan_args::<(), (Option<Option<i64>>, Option<RString>), (), (), (), ()>(args)?;
        let (option_size, option_output_buffer) = args.optional;
        let size = option_size.unwrap_or_default(); // allow nil

        let (buffer, ext_idx): (Option<bytes::Bytes>, EncIndex) = {
            let mut handle = rb_self.0.borrow_mut();

            if !matches!(handle.state, FileState::Reader(_)) {
                return Err(Error::new(
                    ruby.exception_runtime_error(),
                    "I/O operation failed for reading on write-only file.",
                ));
            }

            if let Some(size) = size
                && size < 0
            {
                return Err(Error::new(
                    ruby.exception_arg_error(),
                    format!("negative length {size} given"),
                ));
            }

            // Reject frozen output buffers before advancing the reader so a
            // frozen buffer raises without consuming stream bytes.
            if let Some(output_buffer) = option_output_buffer {
                output_buffer.check_frozen()?;
            }

            let ext_idx = handle.read_encindex(ruby);

            let data = match size {
                Some(0) => {
                    drop(handle);
                    // Ruby returns the given output buffer object for a zero-length read.
                    if let Some(output_buffer) = option_output_buffer {
                        output_buffer.drop_bytes(output_buffer.len())?;
                        return Ok(Some(output_buffer));
                    }
                    Some(bytes::Bytes::new())
                }
                Some(size) => {
                    let mut bs = Vec::new();
                    handle.read_exact_up_to(ruby, size as u64, &mut bs)?;
                    if bs.is_empty() {
                        // when called at end of file, read(positive_integer) returns nil.
                        None
                    } else {
                        Some(bs.into())
                    }
                }
                None => {
                    let mut buffer = Vec::new();
                    handle.read_all_bytes(ruby, &mut buffer)?;
                    Some(buffer.into())
                }
            };
            (data, ext_idx)
        };

        let result = match (size, buffer) {
            // Sized reads return ASCII-8BIT strings, matching Ruby `IO#read(n)`.
            (Some(_), Some(inner)) => Some(ruby.str_from_slice(&inner)),
            // Unsized `read` / `read(nil)` tags the string with the stream's external encoding.
            (None, Some(inner)) => {
                Some(ruby.enc_str_new(inner.as_ref(), RbEncoding::from(ext_idx)))
            }
            (_, None) => None,
        };

        if let Some(output_buffer) = option_output_buffer {
            match result {
                Some(res_str) => {
                    let out_bytes = res_str.to_bytes();
                    // `RString::cat` calls `rb_str_cat` without `rb_sys::protect`.
                    // Call protected `modify_expand` first after releasing the `RefCell`
                    // borrow to validate mutability and reserve capacity cleanly.
                    output_buffer.modify_expand(out_bytes.len())?;
                    output_buffer.cat(&out_bytes);
                }
                None => output_buffer.drop_bytes(output_buffer.len())?,
            }
        }

        Ok(result)
    }

    /// @yard
    /// @def readpartial(maxlen, outbuf = nil)
    /// Reads at most `maxlen` bytes from the stream in a single read operation.
    /// Raises `EOFError` if the stream is already at end of file.
    /// @param maxlen [Integer] maximum number of bytes to read
    /// @param outbuf [String, nil] optional output buffer to replace with the read bytes
    /// @return [String]
    /// @raise [EOFError] when end of file is reached
    /// @raise [ArgumentError] when `maxlen` is negative
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn readpartial(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<RString, Error> {
        let args = scan_args::<(i64,), (Option<RString>,), (), (), (), ()>(args)?;
        let (maxlen,) = args.required;
        let (option_outbuf,) = args.optional;

        if maxlen < 0 {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!("negative length {maxlen} given"),
            ));
        }

        if let Some(outbuf) = option_outbuf {
            outbuf.check_frozen()?;
        }

        let bs: Vec<u8> = {
            let mut handle = rb_self.0.borrow_mut();
            handle.reader_mut(ruby)?;

            if maxlen == 0 {
                drop(handle);
                if let Some(outbuf) = option_outbuf {
                    outbuf.drop_bytes(outbuf.len())?;
                    return Ok(outbuf);
                }
                return Ok(ruby.str_from_slice(b""));
            }

            let maxlen = maxlen as usize;
            if !handle.pushback.is_empty() {
                let take = maxlen.min(handle.pushback.len());
                let mut out = Vec::with_capacity(take);
                for _ in 0..take {
                    if let Some(b) = handle.pushback.pop() {
                        out.push(b);
                    }
                }
                out
            } else {
                let reader = handle.reader_mut(ruby)?;
                let avail = reader
                    .fill_buf()
                    .map_err(|err| format_io_error(ruby, err))?;
                let take = avail.len().min(maxlen);
                let out = avail[..take].to_vec();
                reader.consume(take);
                out
            }
        };

        if bs.is_empty() {
            if let Some(outbuf) = option_outbuf {
                outbuf.drop_bytes(outbuf.len())?;
            }
            return Err(eof_error(ruby));
        }

        let str_data = ruby.str_from_slice(&bs);
        if let Some(outbuf) = option_outbuf {
            outbuf.replace(str_data)?;
            Ok(outbuf)
        } else {
            Ok(str_data)
        }
    }

    /// @yard
    /// @def pread(maxlen, offset, outbuf = nil)
    /// Reads at most `maxlen` bytes starting at `offset` without changing the stream position.
    /// Raises `EOFError` if `offset` is at or past end of file.
    /// @param maxlen [Integer] maximum number of bytes to read
    /// @param offset [Integer] byte offset from the start of the stream
    /// @param outbuf [String, nil] optional output buffer to replace with the read bytes
    /// @return [String]
    /// @raise [EOFError] when `offset` is at or past end of file
    /// @raise [ArgumentError] when `maxlen` is negative
    /// @raise [Errno::EINVAL] when `offset` is negative
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn pread(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<RString, Error> {
        let args = scan_args::<(i64, i64), (Option<RString>,), (), (), (), ()>(args)?;
        let (maxlen, offset) = args.required;
        let (option_outbuf,) = args.optional;

        if maxlen < 0 {
            return Err(Error::new(
                ruby.exception_arg_error(),
                format!("negative length {maxlen} given"),
            ));
        }
        if offset < 0 {
            let exc_class = ruby
                .module_errno()
                .const_get::<_, ExceptionClass>(*EINVAL)
                .unwrap_or_else(|_| ruby.exception_arg_error());
            return Err(Error::new(
                exc_class,
                format!("Invalid argument - pread: Invalid offset argument: {offset}"),
            ));
        }

        if let Some(outbuf) = option_outbuf {
            outbuf.check_frozen()?;
        }

        let bs: Vec<u8> = {
            let mut handle = rb_self.0.borrow_mut();
            let reader = handle.reader_mut(ruby)?;

            if maxlen == 0 {
                drop(handle);
                if let Some(outbuf) = option_outbuf {
                    outbuf.drop_bytes(outbuf.len())?;
                    return Ok(outbuf);
                }
                return Ok(ruby.str_from_slice(b""));
            }

            let saved_pos = reader
                .stream_position()
                .map_err(|err| format_io_error(ruby, err))?;

            let read_res = (|| -> std::io::Result<Vec<u8>> {
                reader.seek(SeekFrom::Start(offset as u64))?;
                let mut buf = Vec::new();
                reader.by_ref().take(maxlen as u64).read_to_end(&mut buf)?;
                Ok(buf)
            })();

            let restore_res = reader.seek(SeekFrom::Start(saved_pos));
            let data = read_res.map_err(|err| format_io_error(ruby, err))?;
            restore_res.map_err(|err| format_io_error(ruby, err))?;
            data
        };

        if bs.is_empty() {
            if let Some(outbuf) = option_outbuf {
                outbuf.drop_bytes(outbuf.len())?;
            }
            return Err(eof_error(ruby));
        }

        let str_data = ruby.str_from_slice(&bs);
        if let Some(outbuf) = option_outbuf {
            outbuf.replace(str_data)?;
            Ok(outbuf)
        } else {
            Ok(str_data)
        }
    }

    /// @yard
    /// @def getbyte
    /// Reads and returns the next 8-bit byte as an `Integer`, or `nil` at end of file.
    /// @return [Integer, nil]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn getbyte(ruby: &Ruby, rb_self: &Self) -> Result<Option<u8>, Error> {
        let mut handle = rb_self.0.borrow_mut();
        handle.read_next_byte(ruby)
    }

    /// @yard
    /// @def readbyte
    /// Reads and returns the next 8-bit byte as an `Integer`, raising `EOFError` at end of file.
    /// @return [Integer]
    /// @raise [EOFError] when end of file is reached
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn readbyte(ruby: &Ruby, rb_self: &Self) -> Result<u8, Error> {
        let mut handle = rb_self.0.borrow_mut();
        match handle.read_next_byte(ruby)? {
            Some(b) => Ok(b),
            None => Err(eof_error(ruby)),
        }
    }

    /// @yard
    /// @def getc
    /// Reads and returns the next character from the stream, or `nil` at end of file.
    /// @return [String, nil]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn getc(ruby: &Ruby, rb_self: &Self) -> Result<Option<RString>, Error> {
        let mut handle = rb_self.0.borrow_mut();
        handle.reader_mut(ruby)?;
        let ext_enc = RbEncoding::from(handle.read_encindex(ruby));
        let max_len = ext_enc.mbmaxlen();
        let min_len = ext_enc.mbminlen();

        let Some(first) = handle.read_next_byte(ruby)? else {
            return Ok(None);
        };

        let mut buf = Vec::with_capacity(max_len);
        buf.push(first);

        if max_len > 1 {
            loop {
                match ext_enc.precise_mbclen(&buf) {
                    MbcLen::NeedMore(_) if buf.len() < max_len => {
                        match handle.read_next_byte(ruby)? {
                            Some(b) => buf.push(b),
                            None => break,
                        }
                    }
                    MbcLen::NeedMore(_) | MbcLen::CharFound(_) => break,
                    MbcLen::Invalid => {
                        // Preserve bytes read past the minimal invalid prefix so
                        // subsequent `getc` / `each_char` calls still see them.
                        if buf.len() > min_len {
                            handle.pushback_bytes(&buf[min_len..]);
                            buf.truncate(min_len);
                        }
                        break;
                    }
                }
            }
        }

        Ok(Some(ruby.enc_str_new(buf.as_slice(), ext_enc)))
    }

    /// @yard
    /// @def readchar
    /// Reads and returns the next character from the stream, raising `EOFError` at end of file.
    /// @return [String]
    /// @raise [EOFError] when end of file is reached
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn readchar(ruby: &Ruby, rb_self: &Self) -> Result<RString, Error> {
        match Self::getc(ruby, rb_self)? {
            Some(ch) => Ok(ch),
            None => Err(eof_error(ruby)),
        }
    }

    /// Shared record-reading implementation backing `gets`, `readline`, `readlines`, and `each_line`.
    /// Updates both `handle.lineno` and Ruby's global `$.` on completed records.
    fn read_record(
        ruby: &Ruby,
        rb_self: &Self,
        sep: Option<RString>,
        limit: Option<i64>,
        chomp: bool,
    ) -> Result<Option<RString>, Error> {
        let ext_idx = {
            let mut handle = rb_self.0.borrow_mut();
            handle.reader_mut(ruby)?;
            handle.read_encindex(ruby)
        };

        let ext_enc = RbEncoding::from(ext_idx);

        // `gets(0)` returns an empty string immediately without advancing or bumping `lineno`.
        if limit == Some(0) {
            return Ok(Some(ruby.enc_str_new(b"", ext_enc)));
        }
        let byte_limit: Option<usize> = match limit {
            Some(n) if n > 0 => Some(n as usize),
            _ => None,
        };

        let is_default_newline = match sep {
            Some(s) => s.to_bytes().as_ref() == b"\n",
            None => false,
        };

        let binary_idx = ruby.ascii8bit_encindex();

        // Encode separator (and newline/CRLF for chomp/paragraph mode) into the stream's external encoding.
        let encode_to_ext = |s: RString| -> Result<Vec<u8>, Error> {
            if ext_idx == binary_idx || s.enc_get() == ext_idx {
                Ok(s.to_bytes().to_vec())
            } else {
                Ok(s.conv_enc(ext_idx)?.to_bytes().to_vec())
            }
        };

        let sep_bytes: Option<Vec<u8>> = match sep {
            Some(s) if s.is_empty() => Some(Vec::new()),
            Some(s) => Some(encode_to_ext(s)?),
            None => None,
        };

        let mbminlen = ext_enc.mbminlen();
        let lf_bytes: Vec<u8> = if mbminlen == 1 {
            vec![b'\n']
        } else {
            encode_to_ext(ruby.str_new("\n"))?
        };
        let crlf_bytes: Vec<u8> = if mbminlen == 1 {
            vec![b'\r', b'\n']
        } else {
            encode_to_ext(ruby.str_new("\r\n"))?
        };

        let (record, new_lineno): (Option<Vec<u8>>, Option<i64>) = {
            let mut handle = rb_self.0.borrow_mut();
            handle.reader_mut(ruby)?;

            let mut buf = Vec::new();
            // Ruby increments `lineno` (and `$.`) only when a record completes via its
            // separator or EOF, not when a read stops early because `byte_limit` was reached.
            let (got_record, completed) = match sep_bytes.as_deref() {
                // `sep = nil`: read remaining stream (up to `byte_limit` if set).
                None => {
                    if let Some(lim) = byte_limit {
                        handle.read_exact_up_to(ruby, lim as u64, &mut buf)?;
                        let hit_eof = buf.len() < lim;
                        handle.finish_multibyte_char(ruby, &ext_enc, &mut buf)?;
                        (!buf.is_empty(), hit_eof)
                    } else {
                        handle.read_all_bytes(ruby, &mut buf)?;
                        (!buf.is_empty(), true)
                    }
                }
                // `sep = ""`: paragraph mode — skip leading newlines, read until `\n\n`.
                Some(b"") => {
                    // Skip leading newlines.
                    while let Some(unit) = handle.read_unit(ruby, mbminlen)? {
                        if unit == lf_bytes {
                            continue;
                        }
                        buf.extend_from_slice(&unit);
                        break;
                    }

                    if !buf.is_empty() {
                        let mut consecutive_lf = 0usize;
                        let mut hit_eof = false;
                        while byte_limit.is_none_or(|lim| buf.len() < lim) {
                            let Some(unit) = handle.read_unit(ruby, mbminlen)? else {
                                hit_eof = true;
                                break;
                            };
                            if unit == lf_bytes {
                                consecutive_lf += 1;
                            } else {
                                consecutive_lf = 0;
                            }
                            buf.extend_from_slice(&unit);
                            if consecutive_lf == 2 {
                                // Consume any additional trailing blank lines so the next paragraph
                                // begins at non-newline content.
                                while let Some(next_unit) = handle.read_unit(ruby, mbminlen)? {
                                    if next_unit != lf_bytes {
                                        handle.pushback_bytes(&next_unit);
                                        break;
                                    }
                                }
                                break;
                            }
                        }
                        if byte_limit.is_some() && consecutive_lf < 2 && !hit_eof {
                            handle.finish_multibyte_char(ruby, &ext_enc, &mut buf)?;
                        }
                        (true, consecutive_lf == 2 || hit_eof || byte_limit.is_none())
                    } else {
                        (false, false)
                    }
                }
                // Non-empty separator.
                Some(delim) => {
                    if delim == b"\n"
                        && byte_limit.is_none()
                        && handle.pushback.is_empty()
                        && mbminlen == 1
                    {
                        let reader = handle.reader_mut(ruby)?;
                        let n = reader
                            .read_until(b'\n', &mut buf)
                            .map_err(|err| format_io_error(ruby, err))?;
                        (n > 0, n > 0)
                    } else {
                        let mut matched_delim = false;
                        let mut hit_eof = false;
                        while byte_limit.is_none_or(|lim| buf.len() < lim) {
                            // Read `mbminlen` bytes at a time so non-ASCII-compatible encodings
                            // like UTF-16 only match delimiters on character boundaries.
                            let Some(unit) = handle.read_unit(ruby, mbminlen)? else {
                                hit_eof = true;
                                break;
                            };
                            buf.extend_from_slice(&unit);
                            if buf.len() >= delim.len() && buf.ends_with(delim) {
                                matched_delim = true;
                                break;
                            }
                        }
                        if !matched_delim && !hit_eof && byte_limit.is_some() && !buf.is_empty() {
                            handle.finish_multibyte_char(ruby, &ext_enc, &mut buf)?;
                        }
                        (
                            !buf.is_empty(),
                            matched_delim || hit_eof || byte_limit.is_none(),
                        )
                    }
                }
            };

            if got_record {
                let updated_lineno = if completed {
                    handle.lineno += 1;
                    Some(handle.lineno)
                } else {
                    None
                };
                if chomp {
                    match sep_bytes.as_deref() {
                        Some(b"") => {
                            // Paragraph mode chomp strips trailing blank lines / newlines.
                            loop {
                                if buf.ends_with(&crlf_bytes) {
                                    buf.truncate(buf.len() - crlf_bytes.len());
                                } else if buf.ends_with(&lf_bytes) {
                                    buf.truncate(buf.len() - lf_bytes.len());
                                } else {
                                    break;
                                }
                            }
                        }
                        Some(_) if is_default_newline => {
                            if buf.ends_with(&crlf_bytes) {
                                buf.truncate(buf.len() - crlf_bytes.len());
                            } else if buf.ends_with(&lf_bytes) {
                                buf.truncate(buf.len() - lf_bytes.len());
                            }
                        }
                        Some(delim) if buf.ends_with(delim) => {
                            buf.truncate(buf.len() - delim.len());
                        }
                        _ => {}
                    }
                }
                (Some(buf), updated_lineno)
            } else {
                (None, None)
            }
        };

        if let Some(lineno) = new_lineno {
            set_global_lineno(lineno);
        }

        Ok(record.map(|bytes| ruby.enc_str_new(bytes.as_slice(), ext_enc)))
    }

    /// @yard
    /// @def gets(sep = $/, limit = nil, chomp: false)
    /// Reads the next line or record from the stream, returning `nil` at end of file.
    ///
    /// Supports the standard Ruby `IO#gets` forms (`gets`, `gets(sep)`, `gets(limit)`,
    /// `gets(sep, limit)`, and `chomp: true`). Updates Ruby's `$_` with the returned
    /// string (or `nil` at EOF) and updates {#lineno} and `$.` when a record completes.
    /// @param sep [String, Integer, nil] record separator, byte limit, or `nil` to read to EOF
    /// @param limit [Integer, nil] maximum bytes per read
    /// @param chomp [Boolean] strip the trailing record separator when true
    /// @return [String, nil]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn gets(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<Option<RString>, Error> {
        let (sep, limit, chomp) = parse_gets_args(ruby, args)?;
        let result = Self::read_record(ruby, rb_self, sep, limit, chomp)?;
        let lastline_val = match result {
            Some(s) => s.as_value(),
            None => ruby.qnil().as_value(),
        };
        set_lastline(lastline_val);
        Ok(result)
    }

    /// @yard
    /// @def readline(sep = $/, limit = nil, chomp: false)
    /// Reads the next line or record from the stream, raising `EOFError` at end of file.
    ///
    /// Accepts the same arguments as {#gets} and updates `$_`, {#lineno}, and `$.`.
    /// @param sep [String, Integer, nil] record separator, byte limit, or `nil` to read to EOF
    /// @param limit [Integer, nil] maximum bytes per read
    /// @param chomp [Boolean] strip the trailing record separator when true
    /// @return [String]
    /// @raise [EOFError] when end of file is reached
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn readline(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<RString, Error> {
        let (sep, limit, chomp) = parse_gets_args(ruby, args)?;
        match Self::read_record(ruby, rb_self, sep, limit, chomp)? {
            Some(line) => {
                set_lastline(line.as_value());
                Ok(line)
            }
            None => Err(eof_error(ruby)),
        }
    }

    /// @yard
    /// @def ungetbyte(byte_or_string)
    /// Pushes back bytes onto the stream so subsequent reads return them first.
    /// @param byte_or_string [Integer, String, nil]
    /// @return [nil]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn ungetbyte(ruby: &Ruby, rb_self: &Self, obj: Value) -> Result<(), Error> {
        {
            let mut handle = rb_self.0.borrow_mut();
            handle.reader_mut(ruby)?;
        }

        if obj.is_nil() {
            return Ok(());
        }

        let bytes: Vec<u8> = if let Some(int) = Integer::from_value(obj) {
            let v: i64 = int.to_i64()?;
            vec![(v & 0xff) as u8]
        } else {
            let s: RString = TryConvert::try_convert(obj)?;
            s.to_bytes().to_vec()
        };

        let mut handle = rb_self.0.borrow_mut();
        handle.reader_mut(ruby)?;
        handle.pushback_bytes(&bytes);
        Ok(())
    }

    /// @yard
    /// @def ungetc(string_or_int)
    /// Pushes back a character or string onto the stream so subsequent reads return it first.
    /// @param string_or_int [String, Integer, nil]
    /// @return [nil]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn ungetc(ruby: &Ruby, rb_self: &Self, obj: Value) -> Result<(), Error> {
        let ext_idx = {
            let mut handle = rb_self.0.borrow_mut();
            handle.reader_mut(ruby)?;
            handle.read_encindex(ruby)
        };

        if obj.is_nil() {
            return Ok(());
        }

        let binary_idx = ruby.ascii8bit_encindex();
        let ext_enc = RbEncoding::from(ext_idx);
        let s: RString = if let Some(int) = Integer::from_value(obj) {
            let code: u32 = int.to_u32()?;
            ruby.chr(code, ext_enc)?
        } else {
            let raw = RString::try_convert(obj)?;
            if ext_idx != binary_idx && raw.enc_get() != ext_idx {
                raw.conv_enc(ext_enc)?
            } else {
                raw
            }
        };

        let bytes = s.to_bytes().to_vec();
        let mut handle = rb_self.0.borrow_mut();
        handle.reader_mut(ruby)?;
        handle.pushback_bytes(&bytes);
        Ok(())
    }

    /// @yard
    /// @def write(*objects)
    /// Writes one or more objects to the stream, converting non-strings via `#to_s`.
    ///
    /// Writes the resulting string bytes directly without transcoding. Raises
    /// `RuntimeError` instead of `IOError` on closed or read-only streams to preserve
    /// backwards compatibility with existing `OpenDal::IO` callers.
    /// @param objects [Array<Object>] values to write
    /// @return [Integer] the total number of bytes written
    /// @raise [RuntimeError] when operate on a closed or read-only stream, or on storage failure
    fn write(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<usize, Error> {
        {
            let handle = rb_self.0.borrow();
            if !matches!(handle.state, FileState::Writer(_)) {
                return Err(Error::new(
                    ruby.exception_runtime_error(),
                    "I/O operation failed for writing on read-only file.",
                ));
            }
        }

        // Convert all arguments while no `RefCell` borrow is held so custom `#to_s`
        // implementations cannot trigger borrow conflicts.
        let mut chunks = Vec::with_capacity(args.len());
        for &arg in args {
            let s = arg.to_r_string()?;
            chunks.push(s.to_bytes());
        }

        let mut handle = rb_self.0.borrow_mut();
        if let FileState::Writer(writer) = &mut handle.state {
            let mut total_written = 0usize;
            for bytes in chunks {
                let len = bytes.len();
                if len > 0 {
                    writer
                        .write(bytes)
                        .map_err(|err| format_magnus_error(ruby, err))?;
                    total_written += len;
                }
            }
            Ok(total_written)
        } else {
            Err(Error::new(
                ruby.exception_runtime_error(),
                "I/O operation failed for writing on read-only file.",
            ))
        }
    }

    /// @yard
    /// @def print(*objects)
    /// Writes each object to the stream separated by `$,` and terminated by `$\`.
    ///
    /// With no arguments, writes the caller's `$_` (matching Ruby `IO#print`).
    /// Raises `RuntimeError` (via {#write}) on closed or read-only streams.
    /// @param objects [Array<Object>] values to print
    /// @return [nil]
    fn print(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<(), Error> {
        let ofs = get_global_var(c"$,");
        let ors = get_global_var(c"$\\");
        let mut to_write: Vec<Value> = Vec::new();

        if args.is_empty() {
            let lastline = get_lastline();
            if !lastline.is_nil() {
                to_write.push(lastline);
            }
        } else {
            for (index, &obj) in args.iter().enumerate() {
                if index > 0 && !ofs.is_nil() {
                    to_write.push(ofs);
                }
                if !obj.is_nil() {
                    to_write.push(obj);
                }
            }
        }

        if !ors.is_nil() {
            to_write.push(ors);
        }

        Self::write(ruby, rb_self, &to_write)?;
        Ok(())
    }
}

impl Io {
    /// @yard
    /// @def seek(offset, whence = IO::SEEK_SET)
    /// Moves the file position based on the offset and whence.
    ///
    /// Only supported on read streams because OpenDAL writers do not support random-access
    /// writes. Raises `RuntimeError` (rather than `IOError` or `Errno::EINVAL`) on invalid
    /// modes or out-of-range positions to preserve backwards compatibility.
    /// @param offset [Integer] The position offset.
    /// @param whence [Integer, Symbol] The reference point:
    ///   - `0` / `IO::SEEK_SET` / `:SET` (Start)
    ///   - `1` / `IO::SEEK_CUR` / `:CUR` (Current position)
    ///   - `2` / `IO::SEEK_END` / `:END` (From the end)
    ///
    /// @return [Integer] always 0 if the seek operation is successful
    /// @raise [ArgumentError] when `whence` is invalid
    /// @raise [RuntimeError] when operate on a closed/write-only stream or on out-of-range seek
    fn seek(ruby: &Ruby, rb_self: &Self, args: &[Value]) -> Result<u8, Error> {
        let args = scan_args::<(i64,), (Option<Value>,), (), (), (), ()>(args)?;
        let (offset,) = args.required;
        let (whence_val,) = args.optional;

        let whence: u8 = match whence_val {
            None => 0,
            Some(val) => {
                if let Some(sym) = Symbol::from_value(val) {
                    if sym == SET {
                        0
                    } else if sym == CUR {
                        1
                    } else if sym == END {
                        2
                    } else {
                        return Err(Error::new(ruby.exception_arg_error(), "invalid whence"));
                    }
                } else {
                    TryConvert::try_convert(val)?
                }
            }
        };

        let mut handle = rb_self.0.borrow_mut();
        let pushback_len = handle.pushback.len() as u64;

        if let FileState::Reader(reader) = &mut handle.state {
            // Calculate the new position first
            let new_reader_position = match whence {
                0 => {
                    // SEEK_SET - absolute position
                    if offset < 0 {
                        return Err(Error::new(
                            ruby.exception_runtime_error(),
                            "Cannot seek to negative reader_position.",
                        ));
                    }
                    offset as u64
                }
                1 => {
                    // SEEK_CUR - match CRuby's `io_unread` + `lseek(SEEK_CUR)`: rewind
                    // by the pushback length when that stays non-negative, otherwise
                    // seek relative to the underlying reader position.
                    let raw_position = reader
                        .stream_position()
                        .map_err(|err| format_io_error(ruby, err))?;
                    let position = if raw_position >= pushback_len {
                        raw_position - pushback_len
                    } else {
                        raw_position
                    };
                    let target = i128::from(position) + i128::from(offset);
                    if target < 0 {
                        return Err(Error::new(
                            ruby.exception_runtime_error(),
                            "Cannot seek before start of stream.",
                        ));
                    }
                    let target = i64::try_from(target).map_err(|_| {
                        Error::new(ruby.exception_runtime_error(), "Seek position overflow.")
                    })?;
                    target as u64
                }
                2 => {
                    // SEEK_END
                    let current_pos = reader
                        .stream_position()
                        .map_err(|err| format_io_error(ruby, err))?;
                    let end_pos = reader
                        .seek(SeekFrom::End(0))
                        .map_err(|err| format_io_error(ruby, err))?;
                    let target = i128::from(end_pos) + i128::from(offset);
                    if target < 0 {
                        let _ = reader.seek(SeekFrom::Start(current_pos));
                        return Err(Error::new(
                            ruby.exception_runtime_error(),
                            "Cannot seek before start of stream.",
                        ));
                    }
                    let Ok(target) = i64::try_from(target) else {
                        let _ = reader.seek(SeekFrom::Start(current_pos));
                        return Err(Error::new(
                            ruby.exception_runtime_error(),
                            "Seek position overflow.",
                        ));
                    };
                    target as u64
                }
                _ => return Err(Error::new(ruby.exception_arg_error(), "invalid whence")),
            };

            reader
                .seek(SeekFrom::Start(new_reader_position))
                .map_err(|err| format_io_error(ruby, err))?;
            handle.pushback.clear();
        } else {
            return Err(Error::new(
                ruby.exception_runtime_error(),
                "Cannot seek from end on write-only stream.",
            ));
        }

        Ok(0)
    }

    /// @yard
    /// @def tell
    /// Returns the current reader position of the file pointer in the stream.
    /// May be negative if more bytes have been pushed back via {#ungetbyte} or {#ungetc}
    /// than have been read from the stream.
    ///
    /// Only supported on read streams (unlike Ruby's `IO#tell`): append-mode writers do
    /// not know the existing object's starting length without an extra `stat` RPC. Raises
    /// `RuntimeError` (rather than `IOError`) on write-only or closed streams to preserve
    /// backwards compatibility.
    /// @return [Integer] the current reader position in bytes
    /// @raise [RuntimeError] when operate on a write-only or closed stream
    fn tell(ruby: &Ruby, rb_self: &Self) -> Result<i64, Error> {
        let mut handle = rb_self.0.borrow_mut();
        let pushback_len = handle.pushback.len();

        match &mut handle.state {
            FileState::Reader(reader) => {
                let raw_pos = reader
                    .stream_position()
                    .map_err(|err| format_io_error(ruby, err))?;
                let logical_pos = i128::from(raw_pos) - (pushback_len as i128);
                i64::try_from(logical_pos).map_err(|_| {
                    Error::new(ruby.exception_runtime_error(), "Stream position overflow.")
                })
            }
            FileState::Writer(_) => Err(Error::new(
                ruby.exception_runtime_error(),
                "I/O operation failed for reading on write only file.",
            )),
            FileState::Closed => Err(Error::new(
                ruby.exception_runtime_error(),
                "I/O operation failed for tell on closed stream.",
            )),
        }
    }

    /// @yard
    /// @def rewind
    /// Positions the stream to the beginning of input, clears pushback bytes, and resets {#lineno} to `0`.
    ///
    /// Only supported on read streams because OpenDAL writers cannot seek back to offset 0.
    /// Raises `RuntimeError` (rather than `IOError`) on write-only or closed streams to
    /// preserve backwards compatibility.
    /// @return [Integer] always 0
    /// @raise [RuntimeError] when operate on a write-only or closed stream
    fn rewind(ruby: &Ruby, rb_self: &Self) -> Result<u8, Error> {
        let mut handle = rb_self.0.borrow_mut();
        if let FileState::Reader(reader) = &mut handle.state {
            reader
                .seek(SeekFrom::Start(0))
                .map_err(|err| format_io_error(ruby, err))?;
            handle.pushback.clear();
            handle.lineno = 0;
            Ok(0)
        } else {
            Err(Error::new(
                ruby.exception_runtime_error(),
                "Cannot seek from end on write-only stream.",
            ))
        }
    }

    /// @yard
    /// @def eof
    /// Checks if the stream is at the end of the file.
    /// @return [Boolean]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn is_eof(ruby: &Ruby, rb_self: &Self) -> Result<bool, Error> {
        let mut handle = rb_self.0.borrow_mut();
        if !handle.pushback.is_empty() {
            handle.reader_mut(ruby)?;
            return Ok(false);
        }
        let reader = handle.reader_mut(ruby)?;
        let position = reader
            .stream_position()
            .map_err(|err| format_io_error(ruby, err))?;
        let end_res = reader.seek(SeekFrom::End(0));
        let restore_res = reader.seek(SeekFrom::Start(position));
        let end_pos = end_res.map_err(|err| format_io_error(ruby, err))?;
        restore_res.map_err(|err| format_io_error(ruby, err))?;
        Ok(position >= end_pos)
    }

    /// @yard
    /// @def length
    /// Returns the total length of the stream in bytes without changing the stream position
    /// or pushback buffer (modeled after `StringIO#length`; not present on core `IO`).
    /// @return [Integer]
    /// @raise [IOError] when operate on a closed or non-readable stream
    fn length(ruby: &Ruby, rb_self: &Self) -> Result<u64, Error> {
        let mut handle = rb_self.0.borrow_mut();
        let reader = handle.reader_mut(ruby)?;
        let position = reader
            .stream_position()
            .map_err(|err| format_io_error(ruby, err))?;
        let end_res = reader.seek(SeekFrom::End(0));
        let restore_res = reader.seek(SeekFrom::Start(position));
        let end_pos = end_res.map_err(|err| format_io_error(ruby, err))?;
        restore_res.map_err(|err| format_io_error(ruby, err))?;
        Ok(end_pos)
    }
}

/// Defines the `OpenDal::IO` class in the given Ruby module and binds its methods.
///
/// This function uses Magnus's built-in Ruby thread-safety features to define the
/// `OpenDal::IO` class and its methods in the provided Ruby module (`gem_module`).
///
/// # Ruby Object Lifetime and Safety
///
/// Ruby objects can only exist in the Ruby heap and are tracked by Ruby's garbage collector (GC).
/// While we can allocate and store Ruby-related objects in the Rust heap, Magnus does not
/// automatically track such objects. Therefore, it is critical to work within Magnus's safety
/// guidelines when integrating Rust objects with Ruby. Read more in the Magnus documentation:
/// [Magnus Safety Documentation](https://github.com/matsadler/magnus#safety).
pub fn include(ruby: &Ruby, gem_module: &RModule) -> Result<(), Error> {
    LazyId::force(&CHOMP, ruby);
    LazyId::force(&TO_STR, ruby);
    LazyId::force(&TO_INT, ruby);
    LazyId::force(&EINVAL, ruby);
    LazyId::force(&SET, ruby);
    LazyId::force(&CUR, ruby);
    LazyId::force(&END, ruby);
    LazyId::force(&MODE, ruby);
    for key in &UNSUPPORTED_ENCODING_OPTION_KEYS {
        LazyId::force(key, ruby);
    }

    let class = gem_module.define_class("IO", ruby.class_object())?;
    class
        .include_module(ruby.module_enumerable())
        .map_err(|err| Error::new(ruby.exception_runtime_error(), err.to_string()))?;

    class.define_method("binmode", method!(Io::binary_mode, 0))?;
    class.define_method("binmode?", method!(Io::is_binary_mode, 0))?;
    class.define_method("close", method!(Io::close, 0))?;
    class.define_method("close_read", method!(Io::close_read, 0))?;
    class.define_method("close_write", method!(Io::close_write, 0))?;
    class.define_method("closed?", method!(Io::is_closed, 0))?;
    class.define_method("closed_read?", method!(Io::is_closed_read, 0))?;
    class.define_method("closed_write?", method!(Io::is_closed_write, 0))?;
    class.define_method("flush", method!(Io::flush, 0))?;
    class.define_method("sync", method!(Io::sync, 0))?;
    class.define_method("sync=", method!(Io::set_sync, 1))?;
    class.define_method("path", method!(Io::path, 0))?;
    class.define_method("isatty", method!(Io::is_tty, 0))?;
    class.define_method("external_encoding", method!(Io::external_encoding, 0))?;
    class.define_method("internal_encoding", method!(Io::internal_encoding, 0))?;
    class.define_method("lineno", method!(Io::lineno, 0))?;
    class.define_method("lineno=", method!(Io::set_lineno, 1))?;
    class.define_method("read", method!(Io::read, -1))?;
    class.define_method("readpartial", method!(Io::readpartial, -1))?;
    class.define_method("pread", method!(Io::pread, -1))?;
    class.define_method("getbyte", method!(Io::getbyte, 0))?;
    class.define_method("readbyte", method!(Io::readbyte, 0))?;
    class.define_method("getc", method!(Io::getc, 0))?;
    class.define_method("readchar", method!(Io::readchar, 0))?;
    class.define_method("gets", method!(Io::gets, -1))?;
    class.define_method("readline", method!(Io::readline, -1))?;
    class.define_private_method("_read_record", method!(Io::read_record, 3))?;
    class.define_method("ungetbyte", method!(Io::ungetbyte, 1))?;
    class.define_method("ungetc", method!(Io::ungetc, 1))?;
    class.define_method("write", method!(Io::write, -1))?;
    class.define_method("print", method!(Io::print, -1))?;
    class.define_method("seek", method!(Io::seek, -1))?;
    class.define_method("tell", method!(Io::tell, 0))?;
    class.define_method("rewind", method!(Io::rewind, 0))?;
    class.define_method("eof", method!(Io::is_eof, 0))?;
    class.define_method("length", method!(Io::length, 0))?;

    Ok(())
}
