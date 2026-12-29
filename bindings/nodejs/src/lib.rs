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

#[macro_use]
extern crate napi_derive;

use std::cell::RefCell;
use std::collections::HashMap;
use std::io::Read;
use std::pin::pin;
use std::sync::Arc;

use futures::TryStreamExt;
use futures::future;
use napi::bindgen_prelude::*;
use opendal::options::{
    ComposeOptions, ComposeSourceOptions, CopyOptions, DeleteOptions, DeleterOptions, ListOptions,
    ReadOptions, ReaderOptions, RenameOptions, RestoreOptions, StatOptions, WriteOptions,
};
use tokio::sync::Mutex;
use tokio::sync::watch;

use crate::error::{CallError, format_napi_error};
use crate::layer::Layer;
use crate::metadata::Metadata;
use crate::validate::parse_expires_secs;

mod capability;
mod checksum;
mod config;
mod config_schema;
mod error;
mod error_kind;
mod layer;
mod metadata;
mod options;
mod validate;

#[napi]
pub struct Operator {
    // Node can free this object while a call is pending, for example when its
    // worker terminates. Pending calls own a clone instead of borrowing `self`.
    async_op: opendal::Operator,
    blocking_op: opendal::blocking::Operator,
}

#[napi]
impl Operator {
    /// @see For the full list of scheme, see https://docs.rs/opendal/latest/opendal/services/index.html
    /// And the options,
    /// please refer to the documentation of the corresponding service for the corresponding parameters.
    /// Note that the current options key is snake_case.
    #[napi(constructor, async_runtime)]
    pub fn new(
        env: &Env,
        scheme: String,
        options: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        let options = options.unwrap_or_default();

        let async_op =
            opendal::Operator::via_iter(scheme, options).map_err(format_napi_error(env))?;

        let blocking_op =
            opendal::blocking::Operator::new(async_op.clone()).map_err(format_napi_error(env))?;

        Ok(Operator {
            async_op,
            blocking_op,
        })
    }

    /// Create a new operator from a URI string.
    ///
    /// The URI encodes the scheme and configuration in a single string, e.g.
    /// `memory://localhost/` or `s3://bucket/path?region=us-east-1`.
    ///
    /// Optional extra key-value options can be passed to override or supplement
    /// the values encoded in the URI.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const op = Operator.fromUri("memory://localhost/");
    /// const op2 = Operator.fromUri("s3://my-bucket/", { region: "us-east-1" });
    /// ```
    #[napi(factory, async_runtime)]
    pub fn from_uri(
        env: &Env,
        uri: String,
        options: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        let options = options.unwrap_or_default();
        let async_op = if options.is_empty() {
            opendal::Operator::from_uri(uri).map_err(format_napi_error(env))?
        } else {
            opendal::Operator::from_uri((uri.as_str(), options)).map_err(format_napi_error(env))?
        };

        let blocking_op =
            opendal::blocking::Operator::new(async_op.clone()).map_err(format_napi_error(env))?;

        Ok(Operator {
            async_op,
            blocking_op,
        })
    }

    /// Create a new operator from typed configuration.
    ///
    /// Pass a `ServiceConfig` object keyed by a bare service `scheme` (for
    /// example, `{ scheme: 's3', bucket: 'my-bucket' }`) and optional runtime
    /// `context` settings and ordered declarative `layers` applied from
    /// innermost to outermost. Use `Operator.fromUri()` when passing a URI.
    ///
    /// Duration options in service, context, and layer configs take a finite
    /// number of milliseconds. Generated service interfaces require non-optional
    /// core `String` fields at compile time; some services also require
    /// additional fields at runtime (such as `fs.root` and `http.endpoint`) and
    /// throw `ErrorKind.ConfigInvalid` if omitted.
    ///
    /// ### Example
    ///
    /// ```typescript
    /// import { Operator } from 'opendal'
    ///
    /// const op = Operator.fromConfig(
    ///   { scheme: 's3', bucket: 'my-bucket', region: 'us-east-1' },
    ///   {
    ///     context: { http: { timeout: 10000 } },
    ///     layers: [{ name: 'timeout', timeout: 5000 }, { name: 'retry', maxTimes: 3 }],
    ///   },
    /// )
    /// ```
    #[napi(factory, async_runtime)]
    pub fn from_config(
        env: &Env,
        #[napi(ts_arg_type = "ServiceConfig")] config: Unknown<'_>,
        #[napi(ts_arg_type = "FromConfigOptions | undefined | null")] options: Option<Unknown<'_>>,
    ) -> Result<Self> {
        let (scheme, options) = config::extract_typed_config(env, config, options)?;

        let async_op =
            opendal::Operator::via_iter(scheme, options).map_err(format_napi_error(env))?;

        let blocking_op =
            opendal::blocking::Operator::new(async_op.clone()).map_err(format_napi_error(env))?;

        Ok(Operator {
            async_op,
            blocking_op,
        })
    }

    /// Get the operations and constraints supported by this operator.
    #[napi]
    pub fn capability(&self) -> Result<capability::Capability> {
        Ok(capability::Capability::new(
            self.async_op.info().capability(),
        ))
    }

    /// Get the storage properties of the composed operator.
    #[napi]
    pub fn hints(&self) -> capability::Hints {
        capability::Hints::new(self.async_op.info().hints())
    }

    /// Get current path's metadata **without cache** directly.
    ///
    /// ### Notes
    /// Use stat if you:
    ///
    /// - Want to detect the outside changes of a path.
    /// - Don’t want to read from cached metadata.
    ///
    /// You may want to use `metadata` if you are working with entries returned by `Lister`. It’s highly possible that metadata you want has already been cached.
    ///
    /// ### Example
    /// Check an existing directory.
    ///
    /// ```javascript
    /// const meta = await op.stat("path/to/dir/");
    /// console.log(meta.isDirectory()); // true
    /// ```
    #[napi(ts_return_type = "Promise<Metadata>")]
    pub fn stat<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::StatOptions>,
    ) -> Result<PromiseRaw<'env, Metadata>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = match options {
                Some(options) => StatOptions::try_from(options)?,
                None => StatOptions::default(),
            };
            let meta = op.stat_options(&path, options).await?;

            Ok(Metadata::new(meta))
        })
    }

    /// Get current path's metadata **without cache** directly and synchronously.
    ///
    /// ### Example
    /// Check an existing directory.
    ///
    /// ```javascript
    /// const meta = op.statSync("path/to/dir/");
    /// console.log(meta.isDirectory()); // true
    /// ```
    #[napi]
    pub fn stat_sync(
        &self,
        env: &Env,
        path: String,
        options: Option<options::StatOptions>,
    ) -> Result<Metadata> {
        let options = match options {
            Some(options) => StatOptions::try_from(options)?,
            None => StatOptions::default(),
        };
        let meta = self
            .blocking_op
            .stat_options(&path, options)
            .map_err(format_napi_error(env))?;

        Ok(Metadata::new(meta))
    }

    /// Check if this operator can work correctly.
    ///
    /// We will send a `list` request to the given path and return any errors we met.
    ///
    /// ### Example
    /// ```javascript
    /// await op.check();
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn check<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, ()>> {
        let op = self.async_op.clone();
        spawn(env, async move { op.check().await.map_err(Into::into) })
    }

    /// Check the op synchronously.
    ///
    /// ### Example
    /// ```javascript
    /// op.checkSync();
    /// ```
    #[napi]
    pub fn check_sync(&self, env: &Env) -> Result<()> {
        self.blocking_op.check().map_err(format_napi_error(env))
    }

    /// Check if this path exists or not.
    ///
    /// ### Example
    /// ```javascript
    /// console.log(await op.exists("path/to/file"));
    /// ```
    #[napi(ts_return_type = "Promise<boolean>")]
    pub fn exists<'env>(&self, env: &'env Env, path: String) -> Result<PromiseRaw<'env, bool>> {
        let op = self.async_op.clone();
        spawn(
            env,
            async move { op.exists(&path).await.map_err(Into::into) },
        )
    }

    /// Check if this path exists or not synchronously.
    ///
    /// ### Example
    /// ```javascript
    /// console.log(op.existsSync("path/to/file"));
    /// ```
    #[napi]
    pub fn exists_sync(&self, env: &Env, path: String) -> Result<bool> {
        self.blocking_op
            .exists(&path)
            .map_err(format_napi_error(env))
    }

    /// Create dir with a given path.
    ///
    /// ### Example
    /// ```javascript
    /// await op.createDir("path/to/dir/");
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn create_dir<'env>(&self, env: &'env Env, path: String) -> Result<PromiseRaw<'env, ()>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            op.create_dir(&path).await.map_err(Into::into)
        })
    }

    /// Create dir with a given path synchronously.
    ///
    /// ### Example
    /// ```javascript
    /// op.createDirSync("path/to/dir/");
    /// ```
    #[napi]
    pub fn create_dir_sync(&self, env: &Env, path: String) -> Result<()> {
        self.blocking_op
            .create_dir(&path)
            .map_err(format_napi_error(env))
    }

    /// Read the whole path into a buffer.
    ///
    /// ### Example
    /// ```javascript
    /// const buf = await op.read("path/to/file");
    /// ```
    #[napi(ts_return_type = "Promise<Buffer>")]
    pub fn read<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::ReadOptions>,
    ) -> Result<PromiseRaw<'env, Buffer>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = ReadOptions::try_from(options.unwrap_or_default())?;
            let res = op.read_options(&path, options).await?.to_vec();
            Ok(res.into())
        })
    }

    /// Create a reader to read the given path.
    ///
    /// It could be used to read large file in a streaming way.
    #[napi(ts_return_type = "Promise<Reader>")]
    pub fn reader<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::ReaderOptions>,
    ) -> Result<PromiseRaw<'env, Reader>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = ReaderOptions::try_from(options.unwrap_or_default())?;
            let r = op.reader_options(&path, options).await?;
            let inner = r.into_futures_async_read(std::ops::RangeFull).await?;
            Ok(Reader {
                inner: Arc::new(ReaderState::new(inner)),
            })
        })
    }

    /// Read the whole path into a buffer synchronously.
    ///
    /// ### Example
    /// ```javascript
    /// const buf = op.readSync("path/to/file");
    /// ```
    #[napi]
    pub fn read_sync(
        &self,
        env: &Env,
        path: String,
        options: Option<options::ReadOptions>,
    ) -> Result<Buffer> {
        let options = ReadOptions::try_from(options.unwrap_or_default())?;
        let res = self
            .blocking_op
            .read_options(&path, options)
            .map_err(format_napi_error(env))?
            .to_vec();
        Ok(res.into())
    }

    /// Create a reader to read the given path synchronously.
    ///
    /// It could be used to read large file in a streaming way.
    #[napi]
    pub fn reader_sync(
        &self,
        env: &Env,
        path: String,
        options: Option<options::ReaderOptions>,
    ) -> Result<BlockingReader> {
        let options = ReaderOptions::try_from(options.unwrap_or_default())?;
        let r = self
            .blocking_op
            .reader_options(&path, options)
            .map_err(format_napi_error(env))?;
        Ok(BlockingReader {
            inner: Some(r.into_std_read(..).map_err(format_napi_error(env))?),
        })
    }

    /// Write bytes into a path.
    ///
    /// ### Example
    /// ```javascript
    /// await op.write("path/to/file", Buffer.from("hello world"));
    /// // or
    /// await op.write("path/to/file", "hello world");
    /// // or
    /// await op.write("path/to/file", Buffer.from("hello world"), { contentType: "text/plain" });
    /// // or, when the service supports it, verify a trusted digest before the write commits.
    /// // A mismatch fails with `ChecksumMismatch` and keeps the stored file.
    /// await op.write("path/to/file", "123456789", {
    ///   checksum: { algorithm: "crc32c", value: Buffer.from("e3069283", "hex") },
    /// });
    /// ```
    #[napi(ts_return_type = "Promise<Metadata>")]
    pub fn write<'env>(
        &self,
        env: &'env Env,
        path: String,
        #[napi(ts_arg_type = "Uint8Array | string")] content: Either<OwnedBuffer, String>,
        options: Option<options::WriteOptions>,
    ) -> Result<PromiseRaw<'env, Metadata>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let c = match content {
                Either::A(buf) => buf.0,
                Either::B(s) => s.into_bytes(),
            };
            let options = WriteOptions::try_from(options.unwrap_or_default())?;
            let metadata = op.write_options(&path, c, options).await?;
            Ok(Metadata::new(metadata))
        })
    }

    /// Write multiple bytes into a path.
    ///
    /// It could be used to write large file in a streaming way.
    #[napi(ts_return_type = "Promise<Writer>")]
    pub fn writer<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::WriteOptions>,
    ) -> Result<PromiseRaw<'env, Writer>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = WriteOptions::try_from(options.unwrap_or_default())?;
            let writer = op.writer_options(&path, options).await?;
            Ok(Writer {
                inner: Arc::new(Mutex::new(WriterState::new(writer))),
            })
        })
    }

    /// Write multiple bytes into a path synchronously.
    ///
    /// It could be used to write large file in a streaming way.
    #[napi]
    pub fn writer_sync(
        &self,
        env: &Env,
        path: String,
        options: Option<options::WriteOptions>,
    ) -> Result<BlockingWriter> {
        let options = WriteOptions::try_from(options.unwrap_or_default())?;
        let writer = self
            .blocking_op
            .writer_options(&path, options)
            .map_err(format_napi_error(env))?;
        Ok(BlockingWriter(WriterState::new(writer)))
    }

    /// Write bytes into a path synchronously.
    ///
    /// ### Example
    /// ```javascript
    /// op.writeSync("path/to/file", Buffer.from("hello world"));
    /// // or
    /// op.writeSync("path/to/file", "hello world");
    /// // or
    /// op.writeSync("path/to/file", Buffer.from("hello world"), { contentType: "text/plain" });
    /// // or, when the service supports it, verify a trusted digest before the write commits.
    /// // A mismatch fails with `ChecksumMismatch` and keeps the stored file.
    /// op.writeSync("path/to/file", "123456789", {
    ///   checksum: { algorithm: "crc32c", value: Buffer.from("e3069283", "hex") },
    /// });
    /// ```
    #[napi]
    pub fn write_sync(
        &self,
        env: &Env,
        path: String,
        #[napi(ts_arg_type = "Uint8Array | string")] content: Either<OwnedBuffer, String>,
        options: Option<options::WriteOptions>,
    ) -> Result<Metadata> {
        let c = match content {
            Either::A(buf) => buf.0,
            Either::B(s) => s.into_bytes(),
        };
        let options = WriteOptions::try_from(options.unwrap_or_default())?;
        let metadata = self
            .blocking_op
            .write_options(&path, c, options)
            .map_err(format_napi_error(env))?;
        Ok(Metadata::new(metadata))
    }

    /// Copy file according to given `from` and `to` path.
    ///
    /// ### Example
    /// ```javascript
    /// await op.copy("path/to/file", "path/to/dest");
    /// await op.copy("path/to/file", "path/to/new", { ifNotExists: true });
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn copy<'env>(
        &self,
        env: &'env Env,
        from: String,
        to: String,
        options: Option<options::CopyOptions>,
    ) -> Result<PromiseRaw<'env, ()>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = CopyOptions::try_from(options.unwrap_or_default())?;
            op.copy_options(&from, &to, options).await?;
            Ok(())
        })
    }

    /// Copy file according to given `from` and `to` path synchronously.
    ///
    /// ### Example
    /// ```javascript
    /// op.copySync("path/to/file", "path/to/dest");
    /// op.copySync("path/to/file", "path/to/new", { ifNotExists: true });
    /// ```
    #[napi]
    pub fn copy_sync(
        &self,
        env: &Env,
        from: String,
        to: String,
        options: Option<options::CopyOptions>,
    ) -> Result<()> {
        let options = CopyOptions::try_from(options.unwrap_or_default())?;
        self.blocking_op
            .copy_options(&from, &to, options)
            .map(|_| ())
            .map_err(format_napi_error(env))
    }

    /// Compose complete source objects into `to` in array order, and return the
    /// metadata of `to`.
    ///
    /// Composition preserves every source object. It does not read source bytes
    /// through the client when the service supports native composition. The
    /// service must advertise `Capability.compose`, as `gcs` does. Otherwise
    /// the operation fails with an error of kind `Unsupported`.
    ///
    /// An empty `sources` fails with an error of kind `ConfigInvalid`.
    /// A `to` that is also a source fails with an error of kind `IsSameFile`.
    ///
    /// ### Example
    /// ```javascript
    /// import { randomUUID } from "node:crypto";
    ///
    /// const chunks = ["first part, ", "second part, ", "last part"];
    /// // One prefix per upload, so concurrent uploads never share a part.
    /// const prefix = `upload/${randomUUID()}`;
    /// const parts = chunks.map((_, i) => `${prefix}/part-${i}`);
    /// const writes = chunks.map((chunk, i) => op.write(parts[i], chunk));
    /// try {
    ///   await Promise.all(writes);
    ///   const metadata = await op.compose(parts, "upload/result", { contentType: "text/plain" });
    ///   console.log(metadata.contentLength); // 34n
    /// } finally {
    ///   // Delete each written part version, so a versioned bucket keeps no copy.
    ///   for (const [i, write] of writes.entries()) {
    ///     const part = await write.catch(() => null);
    ///     if (part) await op.delete(parts[i], { version: part.version ?? undefined });
    ///   }
    /// }
    /// ```
    ///
    /// Compose existing files, using the source version that `stat()` returned,
    /// and only when no file exists at `to`:
    ///
    /// ```javascript
    /// const header = await op.stat("reports/header.csv");
    /// await op.compose([{ path: "reports/header.csv", ifNotChanged: header }, "reports/rows.csv"], "reports/full.csv", {
    ///   ifNotExists: true,
    /// });
    /// ```
    #[napi(ts_return_type = "Promise<Metadata>")]
    pub fn compose<'env>(
        &self,
        env: &'env Env,
        sources: Vec<Either<String, options::ComposeSource>>,
        to: String,
        options: Option<options::ComposeOptions>,
    ) -> Result<PromiseRaw<'env, Metadata>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = ComposeOptions::try_from(options.unwrap_or_default())?;
            let metadata = op
                .compose_options(sources.into_iter().map(compose_source), &to, options)
                .await?;
            Ok(Metadata::new(metadata))
        })
    }

    /// Compose complete source objects into `to` in array order synchronously,
    /// and return the metadata of `to`.
    ///
    /// Composition preserves every source object. It does not read source bytes
    /// through the client when the service supports native composition. The
    /// service must advertise `Capability.compose`, as `gcs` does. Otherwise
    /// the operation fails with an error of kind `Unsupported`.
    ///
    /// An empty `sources` fails with an error of kind `ConfigInvalid`.
    /// A `to` that is also a source fails with an error of kind `IsSameFile`.
    ///
    /// ### Example
    /// ```javascript
    /// import { randomUUID } from "node:crypto";
    ///
    /// const chunks = ["first part, ", "second part, ", "last part"];
    /// // One prefix per upload, so concurrent uploads never share a part.
    /// const prefix = `upload/${randomUUID()}`;
    /// const parts = chunks.map((_, i) => `${prefix}/part-${i}`);
    /// const written = [];
    /// try {
    ///   for (const [i, chunk] of chunks.entries()) written.push(op.writeSync(parts[i], chunk));
    ///   const metadata = op.composeSync(parts, "upload/result", { contentType: "text/plain" });
    ///   console.log(metadata.contentLength); // 34n
    /// } finally {
    ///   // Delete each written part version, so a versioned bucket keeps no copy.
    ///   for (const [i, part] of written.entries()) op.deleteSync(parts[i], { version: part.version ?? undefined });
    /// }
    /// ```
    ///
    /// Compose existing files, using the source version that `statSync()`
    /// returned, and only when no file exists at `to`:
    ///
    /// ```javascript
    /// const header = op.statSync("reports/header.csv");
    /// op.composeSync([{ path: "reports/header.csv", ifNotChanged: header }, "reports/rows.csv"], "reports/full.csv", {
    ///   ifNotExists: true,
    /// });
    /// ```
    #[napi]
    pub fn compose_sync(
        &self,
        env: &Env,
        sources: Vec<Either<String, options::ComposeSource>>,
        to: String,
        options: Option<options::ComposeOptions>,
    ) -> Result<Metadata> {
        let options = ComposeOptions::try_from(options.unwrap_or_default())?;
        let metadata = self
            .blocking_op
            .compose_options(sources.into_iter().map(compose_source), &to, options)
            .map_err(format_napi_error(env))?;
        Ok(Metadata::new(metadata))
    }

    /// Rename file according to given `from` and `to` path.
    ///
    /// It's similar to `mv` command.
    ///
    /// ### Example
    /// ```javascript
    /// await op.rename("path/to/file", "path/to/dest");
    /// await op.rename("path/to/other", "path/to/new", { ifNotExists: true });
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn rename<'env>(
        &self,
        env: &'env Env,
        from: String,
        to: String,
        options: Option<options::RenameOptions>,
    ) -> Result<PromiseRaw<'env, ()>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = options.map_or_else(RenameOptions::default, RenameOptions::from);
            op.rename_options(&from, &to, options)
                .await
                .map_err(Into::into)
        })
    }

    /// Rename file according to given `from` and `to` path synchronously.
    ///
    /// It's similar to `mv` command.
    ///
    /// ### Example
    /// ```javascript
    /// op.renameSync("path/to/file", "path/to/dest");
    /// op.renameSync("path/to/other", "path/to/new", { ifNotExists: true });
    /// ```
    #[napi]
    pub fn rename_sync(
        &self,
        env: &Env,
        from: String,
        to: String,
        options: Option<options::RenameOptions>,
    ) -> Result<()> {
        let options = options.map_or_else(RenameOptions::default, RenameOptions::from);
        self.blocking_op
            .rename_options(&from, &to, options)
            .map_err(format_napi_error(env))
    }

    /// Restore the given path from its latest deleted state.
    ///
    /// With `version`, restore that historical version as the current version
    /// instead. Without it, restoring a live path succeeds, and restoring a path
    /// with no live file and no recoverable deletion state fails with an error
    /// of kind `NotFound`.
    ///
    /// ### Example
    /// ```javascript
    /// await op.delete("path/to/file");
    /// await op.restore("path/to/file");
    /// ```
    ///
    /// Restoring a version needs a service that reports versions, such as `s3`
    /// with bucket versioning:
    ///
    /// ```javascript
    /// const { version } = await op.stat("path/to/file");
    /// if (version === null) {
    ///   throw new Error("this service does not report versions");
    /// }
    /// await op.write("path/to/file", "new content");
    /// await op.restore("path/to/file", { version });
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn restore<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::RestoreOptions>,
    ) -> Result<PromiseRaw<'env, ()>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = options.map_or_else(RestoreOptions::default, RestoreOptions::from);
            op.restore_options(&path, options).await.map_err(Into::into)
        })
    }

    /// Restore the given path from its latest deleted state synchronously.
    ///
    /// With `version`, restore that historical version as the current version
    /// instead. Without it, restoring a live path succeeds, and restoring a path
    /// with no live file and no recoverable deletion state fails with an error
    /// of kind `NotFound`.
    ///
    /// ### Example
    /// ```javascript
    /// op.deleteSync("path/to/file");
    /// op.restoreSync("path/to/file");
    /// ```
    ///
    /// Restoring a version needs a service that reports versions, such as `s3`
    /// with bucket versioning:
    ///
    /// ```javascript
    /// const { version } = op.statSync("path/to/file");
    /// if (version === null) {
    ///   throw new Error("this service does not report versions");
    /// }
    /// op.writeSync("path/to/file", "new content");
    /// op.restoreSync("path/to/file", { version });
    /// ```
    #[napi]
    pub fn restore_sync(
        &self,
        env: &Env,
        path: String,
        options: Option<options::RestoreOptions>,
    ) -> Result<()> {
        let options = options.map_or_else(RestoreOptions::default, RestoreOptions::from);
        self.blocking_op
            .restore_options(&path, options)
            .map_err(format_napi_error(env))
    }

    /// Delete the given path.
    ///
    /// ### Notes
    /// Delete not existing error won’t return errors.
    ///
    /// ### Example
    /// ```javascript
    /// await op.delete("test");
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn delete<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::DeleteOptions>,
    ) -> Result<PromiseRaw<'env, ()>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = options.map_or_else(DeleteOptions::default, DeleteOptions::from);
            op.delete_options(&path, options).await.map_err(Into::into)
        })
    }

    /// Delete the given path synchronously.
    ///
    /// ### Example
    /// ```javascript
    /// op.deleteSync("test");
    /// ```
    #[napi]
    pub fn delete_sync(
        &self,
        env: &Env,
        path: String,
        options: Option<options::DeleteOptions>,
    ) -> Result<()> {
        let options = options.map_or_else(DeleteOptions::default, DeleteOptions::from);
        self.blocking_op
            .delete_options(&path, options)
            .map_err(format_napi_error(env))
    }

    /// Create a deleter that accepts paths incrementally.
    /// Await each `delete()` in order, then await `close()` to finish all accepted deletions.
    #[napi(ts_return_type = "Promise<Deleter>")]
    pub fn deleter<'env>(
        &self,
        env: &'env Env,
        options: Option<options::DeleterOptions>,
    ) -> Result<PromiseRaw<'env, Deleter>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = DeleterOptions::try_from(options.unwrap_or_default())?;
            let deleter = op.deleter_options(options).await?;
            Ok(Deleter(Arc::new(Mutex::new(deleter))))
        })
    }

    /// Create a blocking deleter. Call `close()` to finish all accepted deletions.
    #[napi]
    pub fn deleter_sync(
        &self,
        env: &Env,
        options: Option<options::DeleterOptions>,
    ) -> Result<BlockingDeleter> {
        let options = DeleterOptions::try_from(options.unwrap_or_default())?;
        self.blocking_op
            .deleter_options(options)
            .map(BlockingDeleter)
            .map_err(format_napi_error(env))
    }

    /// Remove given paths.
    ///
    /// ### Notes
    /// If underlying services support delete in batch, we will use batch delete instead.
    ///
    /// ### Examples
    /// ```javascript
    /// await op.remove(["abc", "def"]);
    /// await op.remove(["abc", "def"], { concurrent: 4 });
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn remove<'env>(
        &self,
        env: &'env Env,
        paths: Vec<String>,
        options: Option<options::DeleterOptions>,
    ) -> Result<PromiseRaw<'env, ()>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = DeleterOptions::try_from(options.unwrap_or_default())?;
            let mut deleter = op.deleter_options(options).await?;
            deleter.delete_iter(paths).await?;
            deleter.close().await.map_err(Into::into)
        })
    }

    /// Remove given paths.
    ///
    /// ### Notes
    /// If underlying services support delete in batch, we will use batch delete instead.
    ///
    /// ### Examples
    /// ```javascript
    /// op.removeSync(["abc", "def"]);
    /// op.removeSync(["abc", "def"], { concurrent: 4 });
    /// ```
    #[napi]
    pub fn remove_sync(
        &self,
        env: &Env,
        paths: Vec<String>,
        options: Option<options::DeleterOptions>,
    ) -> Result<()> {
        let options = DeleterOptions::try_from(options.unwrap_or_default())?;
        let mut deleter = self
            .blocking_op
            .deleter_options(options)
            .map_err(format_napi_error(env))?;
        deleter.delete_iter(paths).map_err(format_napi_error(env))?;
        deleter.close().map_err(format_napi_error(env))
    }

    /// List the given path.
    ///
    /// This function will return an array of entries.
    ///
    /// A `path` without a trailing `/` is a prefix: the result holds the entries
    /// whose paths start with it, such as `data/sub/cat.txt` for `data/sub/c`.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const list = await op.list("path/to/dir/");
    /// for (let entry of list) {
    ///   let meta = await op.stat(entry.path());
    ///   if (meta.isFile()) {
    ///     // do something
    ///   }
    /// }
    /// ```
    ///
    /// #### List recursively
    ///
    /// With `recursive` option, you can list recursively.
    ///
    /// ```javascript
    /// const list = await op.list("path/to/dir/", { recursive: true });
    /// for (let entry of list) {
    ///   let meta = await op.stat(entry.path());
    ///   if (meta.isFile()) {
    ///     // do something
    ///   }
    /// }
    /// ```
    #[napi(ts_return_type = "Promise<Array<Entry>>")]
    pub fn list<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::ListOptions>,
    ) -> Result<PromiseRaw<'env, Vec<Entry>>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = options.map_or(ListOptions::default(), ListOptions::from);
            let l = op.list_options(&path, options).await?;

            Ok(l.into_iter().map(Entry).collect())
        })
    }

    /// List the given path synchronously.
    ///
    /// This function will return an array of entries.
    ///
    /// A `path` without a trailing `/` is a prefix: the result holds the entries
    /// whose paths start with it, such as `data/sub/cat.txt` for `data/sub/c`.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const list = op.listSync("path/to/dir/");
    /// for (let entry of list) {
    ///   let meta = op.statSync(entry.path());
    ///   if (meta.isFile()) {
    ///     // do something
    ///   }
    /// }
    /// ```
    ///
    /// #### List recursively
    ///
    /// With `recursive` option, you can list recursively.
    ///
    /// ```javascript
    /// const list = op.listSync("path/to/dir/", { recursive: true });
    /// for (let entry of list) {
    ///   let path = entry.path();
    ///   let meta = entry.metadata();
    ///   if (meta.isFile()) {
    ///     // do something
    ///   }
    /// }
    /// ```
    #[napi]
    pub fn list_sync(
        &self,
        env: &Env,
        path: String,
        options: Option<options::ListOptions>,
    ) -> Result<Vec<Entry>> {
        let options = options.map_or(ListOptions::default(), ListOptions::from);
        let l = self
            .blocking_op
            .list_options(&path, options)
            .map_err(format_napi_error(env))?;

        Ok(l.into_iter().map(Entry).collect())
    }

    /// Create a lister to list entries at given path.
    ///
    /// This function returns a Lister that can be used to iterate over entries
    /// in a streaming manner, which is more memory-efficient for large directories.
    ///
    /// A `path` without a trailing `/` is a prefix: the result holds the entries
    /// whose paths start with it, such as `data/sub/cat.txt` for `data/sub/c`.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const lister = await op.lister("path/to/dir/");
    /// let entry;
    /// while ((entry = await lister.next()) !== null) {
    ///   console.log(entry.path());
    /// }
    /// ```
    ///
    /// #### List recursively
    ///
    /// With `recursive` option, you can list recursively.
    ///
    /// ```javascript
    /// const lister = await op.lister("path/to/dir/", { recursive: true });
    /// let entry;
    /// while ((entry = await lister.next()) !== null) {
    ///   console.log(entry.path());
    /// }
    /// ```
    #[napi(ts_return_type = "Promise<Lister>")]
    pub fn lister<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::ListOptions>,
    ) -> Result<PromiseRaw<'env, Lister>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = options.map_or(ListOptions::default(), ListOptions::from);
            let l = op.lister_options(&path, options).await?;

            Ok(Lister {
                inner: Arc::new(Mutex::new(Some(l))),
            })
        })
    }

    /// Create a lister to list entries at given path synchronously.
    ///
    /// This function returns a BlockingLister that can be used to iterate over entries
    /// in a streaming manner, which is more memory-efficient for large directories.
    ///
    /// A `path` without a trailing `/` is a prefix: the result holds the entries
    /// whose paths start with it, such as `data/sub/cat.txt` for `data/sub/c`.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const lister = op.listerSync("path/to/dir/");
    /// let entry;
    /// while ((entry = lister.next()) !== null) {
    ///   console.log(entry.path());
    /// }
    /// ```
    ///
    /// #### List recursively
    ///
    /// With `recursive` option, you can list recursively.
    ///
    /// ```javascript
    /// const lister = op.listerSync("path/to/dir/", { recursive: true });
    /// let entry;
    /// while ((entry = lister.next()) !== null) {
    ///   console.log(entry.path());
    /// }
    /// ```
    #[napi]
    pub fn lister_sync(
        &self,
        env: &Env,
        path: String,
        options: Option<options::ListOptions>,
    ) -> Result<BlockingLister> {
        let options = options.map_or(ListOptions::default(), ListOptions::from);
        let l = self
            .blocking_op
            .lister_options(&path, options)
            .map_err(format_napi_error(env))?;

        Ok(BlockingLister(Some(l)))
    }

    /// Get a presigned read request. On services that support response
    /// header overrides, `contentDisposition` can set the download filename.
    /// A bounded range must have a positive `size` and a last byte offset
    /// no greater than `2^64 - 1`.
    ///
    /// Unit of `expires` is seconds. The value must be an integer between 1 and
    /// 4294967295.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const req = await op.presignRead(path, 3600, {
    ///   contentDisposition: 'attachment; filename="report.csv"',
    /// });
    /// ```
    #[napi(ts_return_type = "Promise<PresignedRequest>")]
    pub fn presign_read<'env>(
        &self,
        env: &'env Env,
        path: String,
        expires: f64,
        #[napi(
            ts_arg_type = "Omit<ReadOptions, 'chunk' | 'concurrent' | 'contentLengthHint' | 'limit'> | undefined | null"
        )]
        options: Option<options::ReadOptions>,
    ) -> Result<PromiseRaw<'env, PresignedRequest>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = ReadOptions::try_from(options.unwrap_or_default())?;
            if options.range.size().is_some() && options.range.to_header().is_empty() {
                return Err(Error::new(
                    Status::InvalidArg,
                    "offset and size must form a valid HTTP byte range",
                )
                .into());
            }
            let res = op
                .presign_read_options(&path, parse_expires_secs(expires)?, options)
                .await?;
            Ok(PresignedRequest::new(res))
        })
    }

    /// Get a presigned write request. Send the returned headers with the upload.
    /// If you supply a checksum, pass the precomputed digest of the full file.
    ///
    /// Unit of `expires` is seconds. The value must be an integer between 1 and
    /// 4294967295.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const req = await op.presignWrite(path, 3600, { contentType: "text/csv" });
    /// await fetch(req.url, { method: req.method, headers: req.headers, body: data });
    /// ```
    #[napi(ts_return_type = "Promise<PresignedRequest>")]
    pub fn presign_write<'env>(
        &self,
        env: &'env Env,
        path: String,
        expires: f64,
        #[napi(
            ts_arg_type = "(Omit<WriteOptions, 'chunk' | 'concurrent' | 'append' | 'expires' | 'checksum'> & { checksum?: Exclude<WriteOptions['checksum'], string> }) | undefined | null"
        )]
        options: Option<options::WriteOptions>,
    ) -> Result<PromiseRaw<'env, PresignedRequest>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = WriteOptions::try_from(options.unwrap_or_default())?;
            let res = op
                .presign_write_options(&path, parse_expires_secs(expires)?, options)
                .await?;
            Ok(PresignedRequest::new(res))
        })
    }

    /// Get a presigned stat request.
    ///
    /// Unit of `expires` is seconds. The value must be an integer between 1 and
    /// 4294967295.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const req = await op.presignStat(path, 3600, { ifMatch: etag });
    /// ```
    #[napi(ts_return_type = "Promise<PresignedRequest>")]
    pub fn presign_stat<'env>(
        &self,
        env: &'env Env,
        path: String,
        expires: f64,
        #[napi(ts_arg_type = "Omit<StatOptions, 'checksum'> | undefined | null")] options: Option<
            options::StatOptions,
        >,
    ) -> Result<PromiseRaw<'env, PresignedRequest>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = match options {
                Some(options) => StatOptions::try_from(options)?,
                None => StatOptions::default(),
            };
            let res = op
                .presign_stat_options(&path, parse_expires_secs(expires)?, options)
                .await?;
            Ok(PresignedRequest::new(res))
        })
    }

    /// Get a presigned delete request.
    ///
    /// Unit of `expires` is seconds. The value must be an integer between 1 and
    /// 4294967295.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const req = await op.presignDelete(path, 3600, { version });
    /// ```
    #[napi(ts_return_type = "Promise<PresignedRequest>")]
    pub fn presign_delete<'env>(
        &self,
        env: &'env Env,
        path: String,
        expires: f64,
        #[napi(ts_arg_type = "Omit<DeleteOptions, 'recursive'> | undefined | null")]
        options: Option<options::DeleteOptions>,
    ) -> Result<PromiseRaw<'env, PresignedRequest>> {
        let op = self.async_op.clone();
        spawn(env, async move {
            let options = options.map_or_else(DeleteOptions::default, DeleteOptions::from);
            let res = op
                .presign_delete_options(&path, parse_expires_secs(expires)?, options)
                .await?;
            Ok(PresignedRequest::new(res))
        })
    }
}

/// Entry returned by Lister or BlockingLister to represent a path, and it's a relative metadata.
#[napi]
pub struct Entry(opendal::Entry);

#[napi]
impl Entry {
    /// Return the path of this entry.
    #[napi]
    pub fn path(&self) -> String {
        self.0.path().to_string()
    }

    /// Return the name of this entry.
    #[napi]
    pub fn name(&self) -> String {
        self.0.name().to_string()
    }

    /// Return the metadata of this entry.
    #[napi]
    pub fn metadata(&self) -> Metadata {
        Metadata::new(self.0.metadata().clone())
    }
}

#[napi]
pub enum EntryMode {
    /// FILE means the path has data to read.
    FILE,
    /// DIR means the path can be listed.
    DIR,
    /// Unknown means we don't know what we can do on this path.
    Unknown,
}

impl From<opendal::EntryMode> for EntryMode {
    fn from(mode: opendal::EntryMode) -> Self {
        match mode {
            opendal::EntryMode::FILE => EntryMode::FILE,
            opendal::EntryMode::DIR => EntryMode::DIR,
            opendal::EntryMode::Unknown => EntryMode::Unknown,
        }
    }
}

/// BlockingReader is designed to read data from a given path in a blocking
/// manner.
#[napi]
pub struct BlockingReader {
    inner: Option<opendal::blocking::StdReader>,
}

#[napi]
impl BlockingReader {
    #[napi]
    pub fn read(
        &mut self,
        env: &Env,
        #[napi(ts_arg_type = "Uint8Array")] mut buf: Uint8ArraySlice<'_>,
    ) -> Result<usize> {
        // SAFETY: The synchronous call holds the destination exclusively until
        // read returns. No JavaScript runs on this thread during the read.
        self.inner
            .as_mut()
            .ok_or_else(reader_closed_error)?
            .read(unsafe { buf.as_mut() })
            .map_err(format_napi_error(env))
    }

    #[napi(skip_typescript, enumerable = false)]
    pub fn dispose(&mut self) {
        self.inner = None;
    }
}

struct ReaderState {
    reader: Mutex<Option<opendal::FuturesAsyncReader>>,
    closed: watch::Sender<bool>,
}

impl ReaderState {
    fn new(reader: opendal::FuturesAsyncReader) -> Self {
        let (closed, _) = watch::channel(false);
        Self {
            reader: Mutex::new(Some(reader)),
            closed,
        }
    }

    fn mark_closed(&self) {
        self.closed
            .send_if_modified(|closed| !std::mem::replace(closed, true));
    }

    async fn read_buffer(&self, limit: usize) -> std::result::Result<opendal::Buffer, CallError> {
        let closed = self.closed.subscribe();
        let read = async {
            let mut guard = self.reader.lock().await;
            let Some(reader) = guard.as_mut() else {
                return Err(reader_closed_error().into());
            };
            Ok(reader.read_buffer(limit).await?)
        };
        match until_reader_closed(closed, read).await {
            Some(result) => result,
            None => Err(reader_closed_error().into()),
        }
    }

    async fn close(&self) {
        self.mark_closed();
        let mut guard = self.reader.lock().await;
        let _ = guard.take();
    }
}

fn reader_closed_error() -> Error {
    Error::new(Status::Cancelled, "reader is closed")
}

/// Polls `fut` to completion, or returns `None` once the reader is marked
/// closed.
///
/// Each poll checks the closed state before polling `fut`. Once closed, `fut`
/// is not polled again.
async fn until_reader_closed<F: Future>(
    mut closed: watch::Receiver<bool>,
    fut: F,
) -> Option<F::Output> {
    let closed = pin!(closed.wait_for(|&closed| closed));
    let fut = pin!(fut);
    match future::select(closed, fut).await {
        future::Either::Left(_) => None,
        future::Either::Right((output, _)) => Some(output),
    }
}

/// Reader is designed to read data from a given path in an asynchronous
/// manner.
#[napi]
pub struct Reader {
    // Node can free this object while a read is pending, for example when its
    // worker terminates. Pending reads own a clone instead of borrowing `self`.
    inner: Arc<ReaderState>,
}

#[napi]
impl Reader {
    /// Read bytes from this reader into the given buffer.
    ///
    /// Wait for the promise to settle before accessing the buffer again.
    #[napi(ts_return_type = "Promise<bigint>")]
    pub fn read<'env>(
        &self,
        env: &'env Env,
        buf: Uint8Array,
    ) -> Result<PromiseRaw<'env, ReadIntoBuffer>> {
        let inner = self.inner.clone();
        // Only the JS thread may inspect the view. Keep it rooted while I/O runs.
        let requested_len = buf.len();
        spawn(env, async move {
            let chunk = inner.read_buffer(requested_len).await?;
            Ok(ReadIntoBuffer {
                target: buf,
                requested_len,
                chunk,
            })
        })
    }

    /// Read up to `maxBytes` bytes from the same cursor as `read`.
    ///
    /// `maxBytes` must be an integer between 1 and 4294967295. The promise
    /// resolves to a writable Buffer, or `null` at the end of the input.
    #[napi(ts_return_type = "Promise<Buffer | null>")]
    pub fn read_chunk<'env>(
        &self,
        env: &'env Env,
        max_bytes: f64,
    ) -> Result<PromiseRaw<'env, Option<ReadChunk>>> {
        let inner = self.inner.clone();
        spawn(env, async move {
            // N-API's uint32 conversion truncates and wraps JavaScript numbers.
            if !(1.0..=f64::from(u32::MAX)).contains(&max_bytes) || max_bytes.fract() != 0.0 {
                return Err(Error::new(
                    Status::InvalidArg,
                    "maxBytes must be an integer between 1 and 4294967295",
                )
                .into());
            }

            let chunk = inner.read_buffer(max_bytes as usize).await?;
            Ok((!chunk.is_empty()).then_some(ReadChunk(chunk)))
        })
    }

    /// Close this reader, canceling any in-flight or queued reads and
    /// releasing the underlying reader.
    ///
    /// Interrupted, queued, and subsequent `read()` or `readChunk()` calls
    /// reject with an error whose `code` is `'Cancelled'`. Repeated and
    /// concurrent calls are idempotent and wait until the local reader has
    /// been released.
    ///
    /// Wait for any in-flight `read()` promise to settle before reusing the
    /// destination buffer. Destroying a stream returned by
    /// `createReadStream()` does not close the reader automatically.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn close<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, ()>> {
        let inner = self.inner.clone();
        inner.mark_closed();
        spawn(env, async move {
            inner.close().await;
            Ok(())
        })
    }

    #[napi(skip_typescript, enumerable = false)]
    pub fn dispose<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, ()>> {
        self.close(env)
    }
}

thread_local! {
    // Keyed by `napi_env` because an embedder such as Electron can run several
    // Node.js environments on one thread. Each environment's cleanup hook drops
    // its sender when that environment shuts down.
    static ENV_SHUTDOWN: RefCell<HashMap<usize, watch::Sender<()>>> = RefCell::new(HashMap::new());
}

/// Subscribes to the shutdown of the calling Node.js environment.
fn subscribe_env_shutdown(env: &Env) -> Result<watch::Receiver<()>> {
    let key = env.raw() as usize;
    ENV_SHUTDOWN.with_borrow_mut(|senders| {
        if let Some(sender) = senders.get(&key) {
            return Ok(sender.subscribe());
        }
        env.add_env_cleanup_hook(key, |key| {
            let _ = ENV_SHUTDOWN.try_with(|senders| senders.borrow_mut().remove(&key));
        })?;
        let (sender, receiver) = watch::channel(());
        senders.insert(key, sender);
        Ok(receiver)
    })
}

/// Keep storage errors intact on the worker. Only the JS thread can create
/// the Error object that rejects the promise.
fn spawn<T: Send + ToNapiValue + 'static>(
    env: &Env,
    fut: impl Future<Output = std::result::Result<T, CallError>> + Send + 'static,
) -> Result<PromiseRaw<'_, T>> {
    let shutdown = subscribe_env_shutdown(env)?;
    env.spawn_future_with_callback(
        async move {
            unless_env_shutdown(shutdown, fut).await.ok_or_else(|| {
                Error::new(
                    Status::Cancelled,
                    "Node.js environment shut down before the call completed",
                )
            })
        },
        |env, result| result.map_err(format_napi_error(env)),
    )
}

/// Polls `fut` to completion, or returns `None` once its environment shuts
/// down.
///
/// Each poll checks for shutdown before it polls `fut`. If the environment has
/// already shut down, `fut` is not polled again. A shutdown that arrives after
/// that check takes effect at the next poll.
async fn unless_env_shutdown<F: Future>(
    mut env_shutdown: watch::Receiver<()>,
    fut: F,
) -> Option<F::Output> {
    let shutdown = pin!(env_shutdown.changed());
    let fut = pin!(fut);
    match future::select(shutdown, fut).await {
        future::Either::Left(_) => None,
        future::Either::Right((output, _)) => Some(output),
    }
}

/// Copies a JS `Uint8Array` into an owned `Vec<u8>` on the JS thread so async
/// writes never read from an `ArrayBuffer` that JS may detach or mutate.
#[derive(Debug)]
pub struct OwnedBuffer(Vec<u8>);

impl TypeName for OwnedBuffer {
    fn type_name() -> &'static str {
        "Uint8Array"
    }

    fn value_type() -> ValueType {
        ValueType::Object
    }
}

impl ValidateNapiValue for OwnedBuffer {
    unsafe fn validate(
        env: napi::sys::napi_env,
        napi_val: napi::sys::napi_value,
    ) -> Result<napi::sys::napi_value> {
        unsafe { Uint8ArraySlice::validate(env, napi_val) }
    }
}

impl FromNapiValue for OwnedBuffer {
    unsafe fn from_napi_value(
        env: napi::sys::napi_env,
        napi_val: napi::sys::napi_value,
    ) -> Result<Self> {
        let slice = unsafe { Uint8ArraySlice::from_napi_value(env, napi_val)? };
        Ok(Self(slice.as_ref().to_vec()))
    }
}

impl ToNapiValue for OwnedBuffer {
    unsafe fn to_napi_value(env: napi::sys::napi_env, val: Self) -> Result<napi::sys::napi_value> {
        unsafe { Buffer::to_napi_value(env, Buffer::from(val.0)) }
    }
}

/// Copy into the caller's current view on the JS thread at promise resolution.
pub struct ReadIntoBuffer {
    target: Uint8Array,
    requested_len: usize,
    chunk: opendal::Buffer,
}

impl ToNapiValue for ReadIntoBuffer {
    unsafe fn to_napi_value(env: napi::sys::napi_env, val: Self) -> Result<napi::sys::napi_value> {
        // The original pointer may be stale after detachment or resizing. Reacquire
        // the view and finish copying before returning control to JavaScript.
        let view = unsafe { Uint8Array::to_napi_value(env, val.target)? };
        let buf = unsafe { <&mut [u8]>::from_napi_value(env, view)? };
        if buf.len() < val.requested_len {
            return Err(Error::new(
                Status::GenericFailure,
                "Destination buffer was detached or shrunk while read was in progress",
            ));
        }

        let mut copied = 0;
        for part in val.chunk {
            buf[copied..copied + part.len()].copy_from_slice(&part);
            copied += part.len();
        }
        unsafe { usize::to_napi_value(env, copied) }
    }
}

// Choose the buffer's backing allocation on the JS thread at Promise resolution.
pub struct ReadChunk(opendal::Buffer);

impl ToNapiValue for ReadChunk {
    unsafe fn to_napi_value(env: napi::sys::napi_env, val: Self) -> Result<napi::sys::napi_value> {
        let mut chunk = val.0;
        let len = chunk.len();
        let first = chunk.next().expect("read chunk is nonempty");

        if first.len() == len {
            drop(chunk);
            // Shared and static bytes must be copied before JS can mutate them.
            // A unique slice can still have spare capacity or an offset into
            // a larger allocation. Only transfer a right-sized Vec to Node.
            let js_env = napi::Env::from_raw(env);
            let output = match first.try_into_mut() {
                Ok(owned) if owned.capacity() == len => {
                    let data = Vec::from(owned);
                    if data.capacity() == len {
                        return unsafe { Buffer::to_napi_value(env, Buffer::from(data)) };
                    }
                    BufferSlice::copy_from(&js_env, data)?
                }
                Ok(owned) => BufferSlice::copy_from(&js_env, owned)?,
                Err(shared) => BufferSlice::copy_from(&js_env, shared)?,
            };
            return unsafe { <&BufferSlice>::to_napi_value(env, &output) };
        }

        let mut data = std::ptr::null_mut();
        let mut result = std::ptr::null_mut();
        napi::check_status!(unsafe {
            napi::sys::napi_create_buffer(env, len, &mut data, &mut result)
        })?;
        let mut offset = 0;
        for part in std::iter::once(first).chain(chunk) {
            // The parts cover exactly `len` bytes. Node owns the destination,
            // and the new buffer cannot be reached from JS until it is returned.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    part.as_ptr(),
                    data.cast::<u8>().add(offset),
                    part.len(),
                );
            }
            offset += part.len();
        }
        Ok(result)
    }
}

// Only successful close or abort makes disposal a no-op. In particular, a
// failed abort prevents more writes but still needs to be retried.
struct WriterState<W> {
    writer: W,
    finished: bool,
}

impl<W> WriterState<W> {
    fn new(writer: W) -> Self {
        Self {
            writer,
            finished: false,
        }
    }
}

impl WriterState<opendal::Writer> {
    async fn close(&mut self) -> opendal::Result<opendal::Metadata> {
        let metadata = self.writer.close().await?;
        self.finished = true;
        Ok(metadata)
    }

    async fn abort(&mut self) -> opendal::Result<()> {
        self.writer.abort().await?;
        self.finished = true;
        Ok(())
    }
}

/// BlockingWriter is designed to write data into a given path in a blocking
/// manner.
#[napi]
pub struct BlockingWriter(WriterState<opendal::blocking::Writer>);

#[napi]
impl BlockingWriter {
    /// Write bytes into this writer.
    ///
    /// ### Example
    /// ```javascript
    /// const writer = op.writerSync("path/to/file");
    /// writer.write(Buffer.from("hello world"));
    /// writer.close();
    /// ```
    #[napi]
    pub fn write(
        &mut self,
        env: &Env,
        #[napi(ts_arg_type = "Uint8Array | string")] content: Either<OwnedBuffer, String>,
    ) -> Result<()> {
        let c = match content {
            Either::A(buf) => buf.0,
            Either::B(s) => s.into_bytes(),
        };
        self.0.writer.write(c).map_err(format_napi_error(env))
    }

    /// Close this writer.
    ///
    /// A failed close can leave an unfinished upload, such as an S3 multipart
    /// upload. Call `abort()` to release it.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const writer = op.writerSync("path/to/file");
    /// writer.write(Buffer.from("hello world"));
    /// writer.close();
    /// ```
    #[napi]
    pub fn close(&mut self, env: &Env) -> Result<()> {
        self.0.writer.close().map_err(format_napi_error(env))?;
        self.0.finished = true;
        Ok(())
    }

    /// Abort an unfinished write and release resources held by the service.
    ///
    /// Once abort starts, `write()` and `close()` fail, even if abort fails. A
    /// failed abort can be retried. Services that write directly to the
    /// destination may leave partial data.
    ///
    /// ### Example
    ///
    /// ```javascript
    /// const writer = op.writerSync("path/to/file");
    /// try {
    ///   writer.write(Buffer.from("hello world"));
    ///   writer.close();
    /// } catch (error) {
    ///   writer.abort();
    ///   throw error;
    /// }
    /// ```
    #[napi]
    pub fn abort(&mut self, env: &Env) -> Result<()> {
        self.0.writer.abort().map_err(format_napi_error(env))?;
        self.0.finished = true;
        Ok(())
    }

    #[napi(skip_typescript, enumerable = false)]
    pub fn dispose(&mut self, env: &Env) -> Result<()> {
        if !self.0.finished {
            self.abort(env)?;
        }
        Ok(())
    }
}

/// Writer is designed to write data into a given path in an asynchronous
/// manner.
#[napi]
pub struct Writer {
    // Node can free this object while a call is pending, for example when its
    // worker terminates. Pending calls own a clone instead of borrowing `self`.
    inner: Arc<Mutex<WriterState<opendal::Writer>>>,
}

#[napi]
impl Writer {
    /// Write bytes into this writer.
    ///
    /// Concurrent calls are serialized in the order they acquire the lock.
    ///
    /// ### Example
    /// ```javascript
    /// const writer = await op.writer("path/to/file");
    /// await writer.write(Buffer.from("hello world"));
    /// await writer.close();
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn write<'env>(
        &self,
        env: &'env Env,
        #[napi(ts_arg_type = "Uint8Array | string")] content: Either<OwnedBuffer, String>,
    ) -> Result<PromiseRaw<'env, ()>> {
        let inner = self.inner.clone();
        spawn(env, async move {
            let c = match content {
                Either::A(buf) => buf.0,
                Either::B(s) => s.into_bytes(),
            };
            let mut inner = inner.lock().await;
            inner.writer.write(c).await.map_err(Into::into)
        })
    }

    /// Close this writer.
    ///
    /// A failed close can leave an unfinished upload, such as an S3 multipart
    /// upload. Call `abort()` to release it.
    ///
    /// ### Example
    /// ```javascript
    /// const writer = await op.writer("path/to/file");
    /// await writer.write(Buffer.from("hello world"));
    /// await writer.close();
    /// ```
    #[napi(ts_return_type = "Promise<void>")]
    pub fn close<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, ()>> {
        let inner = self.inner.clone();
        spawn(env, async move {
            let mut inner = inner.lock().await;
            inner.close().await?;
            Ok(())
        })
    }

    /// Abort an unfinished write and release resources held by the service.
    ///
    /// Once abort starts, `write()` and `close()` fail, even if abort fails. A
    /// failed abort can be retried. Services that write directly to the
    /// destination may leave partial data.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn abort<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, ()>> {
        let inner = self.inner.clone();
        spawn(env, async move {
            let mut inner = inner.lock().await;
            inner.abort().await.map_err(Into::into)
        })
    }

    #[napi(skip_typescript, enumerable = false)]
    pub fn dispose<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, ()>> {
        let inner = self.inner.clone();
        spawn(env, async move {
            let mut inner = inner.lock().await;
            if !inner.finished {
                inner.abort().await?;
            }
            Ok(())
        })
    }
}

/// Deletes paths incrementally, batching requests when the service supports it.
#[napi]
pub struct Deleter(Arc<Mutex<opendal::Deleter>>);

#[napi]
impl Deleter {
    /// Submit one path with its own delete options. Await this call before the next operation.
    /// Success means the path was accepted. Errors can still surface at `close()`.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn delete<'env>(
        &self,
        env: &'env Env,
        path: String,
        options: Option<options::DeleteOptions>,
    ) -> Result<PromiseRaw<'env, ()>> {
        let inner = self.0.clone();
        spawn(env, async move {
            let options = options.map_or_else(DeleteOptions::default, DeleteOptions::from);
            let mut inner = inner.lock().await;
            inner.delete((path, options)).await.map_err(Into::into)
        })
    }

    /// Flush accepted deletions and wait for completion. Failures can leave some paths deleted.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn close<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, ()>> {
        let inner = self.0.clone();
        spawn(env, async move {
            inner.lock().await.close().await.map_err(Into::into)
        })
    }
}

/// Blocking counterpart of Deleter.
#[napi]
pub struct BlockingDeleter(opendal::blocking::Deleter);

#[napi]
impl BlockingDeleter {
    /// Submit one path with its own delete options.
    /// Success means the path was accepted. Errors can still surface at `close()`.
    #[napi]
    pub fn delete(
        &mut self,
        env: &Env,
        path: String,
        options: Option<options::DeleteOptions>,
    ) -> Result<()> {
        let options = options.map_or_else(DeleteOptions::default, DeleteOptions::from);
        self.0
            .delete((path, options))
            .map_err(format_napi_error(env))
    }

    /// Flush accepted deletions and wait for completion. Failures can leave some paths deleted.
    #[napi]
    pub fn close(&mut self, env: &Env) -> Result<()> {
        self.0.close().map_err(format_napi_error(env))
    }
}

/// Lister is designed to list entries at a given path in an asynchronous
/// manner.
#[napi]
pub struct Lister {
    // Node can free this object while a call is pending, for example when its
    // worker terminates. Pending calls own a clone instead of borrowing `self`.
    inner: Arc<Mutex<Option<opendal::Lister>>>,
}

#[napi]
impl Lister {
    /// Return the next entry, or `null` when the lister is exhausted.
    ///
    /// Concurrent calls are serialized, so each entry is returned exactly once.
    #[napi(ts_return_type = "Promise<Entry | null>")]
    pub fn next<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, Option<Entry>>> {
        let inner = self.inner.clone();
        spawn(env, async move {
            let mut inner = inner.lock().await;
            let Some(lister) = inner.as_mut() else {
                return Ok(None);
            };
            Ok(lister.try_next().await?.map(Entry))
        })
    }

    #[napi(skip_typescript, enumerable = false)]
    pub fn dispose<'env>(&self, env: &'env Env) -> Result<PromiseRaw<'env, ()>> {
        let inner = self.inner.clone();
        spawn(env, async move {
            *inner.lock().await = None;
            Ok(())
        })
    }
}

/// BlockingLister is designed to list entries at a given path in a blocking
/// manner.
#[napi]
pub struct BlockingLister(Option<opendal::blocking::Lister>);

/// Method `next` can be confused for the standard trait method `std::iter::Iterator::next`.
/// But in JavaScript, it is also customary to use the next method directly to get the next element.
/// Therefore, disable this clippy.
/// It can be removed after a complete implementation of `Generator`.
/// FYI: <https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Generator>
#[napi]
#[allow(clippy::should_implement_trait)]
impl BlockingLister {
    #[napi]
    pub fn next(&mut self, env: &Env) -> Result<Option<Entry>> {
        Ok(self
            .0
            .as_mut()
            .and_then(Iterator::next)
            .transpose()
            .map_err(format_napi_error(env))?
            .map(Entry))
    }

    #[napi(skip_typescript, enumerable = false)]
    pub fn dispose(&mut self) {
        self.0 = None;
    }
}

/// PresignedRequest is a presigned request return by `presign`.
#[napi(object)]
pub struct PresignedRequest {
    /// HTTP method of this request.
    pub method: String,
    /// URL of this request.
    pub url: String,
    /// HTTP headers of this request.
    pub headers: HashMap<String, String>,
}

impl PresignedRequest {
    pub fn new(req: opendal::raw::PresignedRequest) -> Self {
        let method = req.method().to_string();
        let url = req.uri().to_string();
        let headers = req
            .header()
            .iter()
            .map(|(k, v)| {
                (
                    k.as_str().to_string(),
                    v.to_str()
                        .expect("header value contains non visible ascii characters")
                        .to_string(),
                )
            })
            .collect();
        Self {
            method,
            url,
            headers,
        }
    }
}

#[napi]
impl Operator {
    /// Add a layer to this operator.
    #[napi(async_runtime)]
    pub fn layer(&self, env: &Env, layer: &External<Layer>) -> Result<Self> {
        let async_op = layer.inner.layer(self.async_op.clone());

        let blocking_op =
            opendal::blocking::Operator::new(async_op.clone()).map_err(format_napi_error(env))?;

        Ok(Self {
            async_op,
            blocking_op,
        })
    }
}

fn compose_source(
    source: Either<String, options::ComposeSource>,
) -> (String, ComposeSourceOptions) {
    match source {
        Either::A(path) => (path, ComposeSourceOptions::default()),
        Either::B(source) => source.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll, Waker};

    use futures::executor::block_on;
    use tokio::sync::watch;

    use super::{ReaderState, unless_env_shutdown, until_reader_closed};

    // The tests use no napi types: a test binary has no Node.js to provide
    // N-API symbols, and dropping a `napi::Error` calls them.
    #[test]
    fn unless_env_shutdown_does_not_poll_after_shutdown() {
        let (sender, env_shutdown) = watch::channel(());
        drop(sender);
        let polled = AtomicBool::new(false);

        let output = block_on(unless_env_shutdown(env_shutdown, async {
            polled.store(true, Ordering::SeqCst);
        }));

        assert_eq!(output, None);
        assert!(!polled.load(Ordering::SeqCst));
    }

    #[test]
    fn until_reader_closed_does_not_poll_after_closed() {
        let (_sender, closed) = watch::channel(true);
        let polled = AtomicBool::new(false);

        let output = block_on(until_reader_closed(closed, async {
            polled.store(true, Ordering::SeqCst);
        }));

        assert_eq!(output, None);
        assert!(!polled.load(Ordering::SeqCst));
    }

    #[test]
    fn until_reader_closed_cancels_pending_future() {
        let (sender, closed) = watch::channel(false);
        let mut fut = pin!(until_reader_closed(closed, std::future::pending::<()>()));
        let mut cx = Context::from_waker(Waker::noop());

        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);

        sender.send_if_modified(|closed| !std::mem::replace(closed, true));
        assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(None));
    }

    #[test]
    fn reader_state_concurrent_close_waits_for_release() {
        let state = block_on(async {
            let op = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
            op.write("file", "hello").await.unwrap();
            let reader = op
                .reader("file")
                .await
                .unwrap()
                .into_futures_async_read(..)
                .await
                .unwrap();
            ReaderState::new(reader)
        });

        let guard = block_on(state.reader.lock());
        let mut close_first = pin!(state.close());
        let mut close_second = pin!(state.close());
        let mut cx = Context::from_waker(Waker::noop());

        assert_eq!(close_first.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(close_second.as_mut().poll(&mut cx), Poll::Pending);
        assert!(*state.closed.borrow());

        drop(guard);

        assert_eq!(close_first.as_mut().poll(&mut cx), Poll::Ready(()));
        assert_eq!(close_second.as_mut().poll(&mut cx), Poll::Ready(()));
        assert!(block_on(state.reader.lock()).is_none());

        block_on(state.close());
    }
}
