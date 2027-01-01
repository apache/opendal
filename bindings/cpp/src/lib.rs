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

#[cfg(feature = "async")]
mod r#async;
mod capability;
mod deleter;
mod layer;
mod lister;
mod metadata;
mod options;
mod reader;
mod types;
mod writer;

#[cfg(feature = "testing")]
mod test_support;

#[cfg(test)]
mod options_test;

pub use layer::LayerBuilder;

use std::collections::HashMap;
use std::sync::LazyLock;

use anyhow::Result;
use deleter::Deleter;
use lister::Lister;
use opendal as od;
use reader::Reader;
use writer::Writer;

#[cfg(feature = "testing")]
use test_support::{FlakyDeleterFixture, MockComposeFixture, MockRestoreFixture};

static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
});

#[cxx::bridge(namespace = "opendal::ffi")]
mod ffi {
    struct HashMapValue {
        key: String,
        value: String,
    }

    #[cxx_name = "SeekDir"]
    enum SeekFrom {
        Start = 0,
        Current = 1,
        End = 2,
    }

    struct OptionalEntry {
        has_value: bool,
        value: Entry,
    }

    struct Entry {
        path: String,
    }

    struct ComposeSource {
        path: String,
        options: FfiComposeSourceOptions,
    }

    // Generated from core by `dev/src/generate/cpp.rs`; see src/capability.rs.
    unsafe extern "C++" {
        include!("opendal-cpp/src/capability.rs.h");
        type Capability = crate::capability::ffi::Capability;
        type Hints = crate::capability::ffi::Hints;
    }

    // Generated from core by `dev/src/generate/cpp.rs`; see src/metadata.rs.
    unsafe extern "C++" {
        include!("opendal-cpp/src/metadata.rs.h");
        #[namespace = "opendal::ffi::metadata"]
        type Metadata = crate::metadata::ffi::Metadata;
    }

    // Generated from core by `dev/src/generate/cpp.rs`; see src/options.rs.
    unsafe extern "C++" {
        include!("opendal-cpp/src/options.rs.h");
        #[namespace = "opendal::ffi::options"]
        type FfiListOptions = crate::options::ffi::FfiListOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiStatOptions = crate::options::ffi::FfiStatOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiDeleteOptions = crate::options::ffi::FfiDeleteOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiReadOptions = crate::options::ffi::FfiReadOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiReaderOptions = crate::options::ffi::FfiReaderOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiWriteOptions = crate::options::ffi::FfiWriteOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiCopyOptions = crate::options::ffi::FfiCopyOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiRenameOptions = crate::options::ffi::FfiRenameOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiDeleterOptions = crate::options::ffi::FfiDeleterOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiRestoreOptions = crate::options::ffi::FfiRestoreOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiComposeSourceOptions = crate::options::ffi::FfiComposeSourceOptions;
        #[namespace = "opendal::ffi::options"]
        type FfiComposeOptions = crate::options::ffi::FfiComposeOptions;
    }

    extern "Rust" {
        type Operator;
        type Reader;
        type Lister;
        type Writer;
        type Deleter;
        type LayerBuilder;

        fn layer_builder_new() -> Box<LayerBuilder>;
        fn add_timeout(self: &mut LayerBuilder, timeout_ns: u64, io_timeout_ns: u64);
        fn add_retry(
            self: &mut LayerBuilder,
            jitter: bool,
            factor: f32,
            min_delay_ns: u64,
            max_delay_ns: u64,
            max_times: u64,
        );

        // cxx::UniquePtr isn't yet supported in stable Rust. We'll adopt it once support becomes available
        fn new_operator(
            scheme: &str,
            configs: Vec<HashMapValue>,
            layers: &LayerBuilder,
        ) -> Result<*mut Operator>;
        unsafe fn delete_operator(op: *mut Operator);

        fn read(self: &Operator, path: &str) -> Result<Vec<u8>>;
        fn read_options(self: &Operator, path: &str, opts: FfiReadOptions) -> Result<Vec<u8>>;
        fn write(self: &Operator, path: &str, bs: &[u8]) -> Result<()>;
        fn write_options(
            self: &Operator,
            path: &str,
            bs: &[u8],
            opts: FfiWriteOptions,
        ) -> Result<()>;
        fn exists(self: &Operator, path: &str) -> Result<bool>;
        fn create_dir(self: &Operator, path: &str) -> Result<()>;
        fn copy(self: &Operator, src: &str, dst: &str) -> Result<()>;
        fn copy_options(self: &Operator, src: &str, dst: &str, opts: FfiCopyOptions) -> Result<()>;
        fn compose(self: &Operator, sources: Vec<String>, target: &str) -> Result<Metadata>;
        fn compose_options(
            self: &Operator,
            sources: Vec<String>,
            target: &str,
            opts: FfiComposeOptions,
        ) -> Result<Metadata>;
        fn compose_sources(
            self: &Operator,
            sources: Vec<ComposeSource>,
            target: &str,
        ) -> Result<Metadata>;
        fn compose_sources_options(
            self: &Operator,
            sources: Vec<ComposeSource>,
            target: &str,
            opts: FfiComposeOptions,
        ) -> Result<Metadata>;
        fn rename(self: &Operator, src: &str, dst: &str) -> Result<()>;
        fn rename_options(
            self: &Operator,
            src: &str,
            dst: &str,
            opts: FfiRenameOptions,
        ) -> Result<()>;
        fn restore(self: &Operator, path: &str) -> Result<()>;
        fn restore_options(self: &Operator, path: &str, opts: FfiRestoreOptions) -> Result<()>;
        fn remove(self: &Operator, path: &str) -> Result<()>;
        fn remove_options(self: &Operator, path: &str, opts: FfiDeleteOptions) -> Result<()>;
        fn stat(self: &Operator, path: &str) -> Result<Metadata>;
        fn stat_options(self: &Operator, path: &str, opts: FfiStatOptions) -> Result<Metadata>;
        fn list(self: &Operator, path: &str) -> Result<Vec<Entry>>;
        fn list_options(self: &Operator, path: &str, opts: FfiListOptions) -> Result<Vec<Entry>>;
        fn reader(self: &Operator, path: &str) -> Result<*mut Reader>;
        fn reader_options(
            self: &Operator,
            path: &str,
            opts: FfiReaderOptions,
        ) -> Result<*mut Reader>;
        fn lister(self: &Operator, path: &str) -> Result<*mut Lister>;
        fn lister_options(self: &Operator, path: &str, opts: FfiListOptions)
        -> Result<*mut Lister>;
        fn writer(self: &Operator, path: &str) -> Result<*mut Writer>;
        fn writer_options(
            self: &Operator,
            path: &str,
            opts: FfiWriteOptions,
        ) -> Result<*mut Writer>;
        fn deleter(self: &Operator) -> Result<*mut Deleter>;
        fn deleter_options(self: &Operator, opts: FfiDeleterOptions) -> Result<*mut Deleter>;
        fn info(self: &Operator) -> Result<Capability>;
        fn hints(self: &Operator) -> Result<Hints>;

        unsafe fn delete_reader(reader: *mut Reader);
        fn read(self: &mut Reader, buf: &mut [u8]) -> Result<usize>;
        fn read_at(self: &Reader, buf: &mut [u8], offset: u64) -> Result<usize>;
        fn seek(self: &mut Reader, offset: i64, dir: SeekFrom) -> Result<u64>;

        unsafe fn delete_writer(writer: *mut Writer);
        fn write(self: &mut Writer, bs: &[u8]) -> Result<()>;
        fn flush(self: &mut Writer) -> Result<()>;
        fn close(self: &mut Writer) -> Result<()>;

        unsafe fn delete_lister(lister: *mut Lister);
        fn next(self: &mut Lister) -> Result<OptionalEntry>;

        unsafe fn delete_deleter(deleter: *mut Deleter);
        fn remove(self: &mut Deleter, path: &str) -> Result<()>;
        fn remove_options(self: &mut Deleter, path: &str, opts: FfiDeleteOptions) -> Result<()>;
        fn close(self: &mut Deleter) -> Result<()>;

        #[cfg(feature = "testing")]
        fn new_test_operator_with_capability_overrides(
            scheme: &str,
            configs: Vec<HashMapValue>,
            layers: &LayerBuilder,
            capability_overrides: &str,
        ) -> Result<*mut Operator>;
        #[cfg(feature = "testing")]
        fn test_cleanup_path_versions(op: &Operator, path: &str) -> Result<()>;
        #[cfg(feature = "testing")]
        fn new_test_hanging_operator(layers: &LayerBuilder) -> Result<*mut Operator>;
        #[cfg(feature = "testing")]
        fn new_test_retryable_operator(layers: &LayerBuilder) -> Result<*mut Operator>;
        #[cfg(feature = "testing")]
        fn test_retryable_attempt_count() -> u64;
        #[cfg(feature = "testing")]
        fn new_test_content_language_operator(
            path: &str,
            content_language: &str,
        ) -> Result<*mut Operator>;
        #[cfg(feature = "testing")]
        type FlakyDeleterFixture;
        #[cfg(feature = "testing")]
        fn new_test_flaky_deleter_fixture(
            fail_delete_times: u64,
            fail_close_times: u64,
        ) -> Result<Box<FlakyDeleterFixture>>;
        #[cfg(feature = "testing")]
        fn take_operator(self: &mut FlakyDeleterFixture) -> Result<*mut Operator>;
        #[cfg(feature = "testing")]
        fn delete_count(self: &FlakyDeleterFixture) -> u64;
        #[cfg(feature = "testing")]
        fn close_count(self: &FlakyDeleterFixture) -> u64;
        #[cfg(feature = "testing")]
        fn drop_count(self: &FlakyDeleterFixture) -> u64;
        #[cfg(feature = "testing")]
        type MockRestoreFixture;
        #[cfg(feature = "testing")]
        fn new_test_restore_fixture(
            cap_restore: bool,
            cap_restore_with_version: bool,
            cap_restore_with_if_not_exists: bool,
        ) -> Result<Box<MockRestoreFixture>>;
        #[cfg(feature = "testing")]
        fn take_operator(self: &mut MockRestoreFixture) -> Result<*mut Operator>;
        #[cfg(feature = "testing")]
        fn set_error(self: &MockRestoreFixture, kind: &str, message: &str) -> Result<()>;
        #[cfg(feature = "testing")]
        fn clear_error(self: &MockRestoreFixture);
        #[cfg(feature = "testing")]
        fn call_count(self: &MockRestoreFixture) -> u64;
        #[cfg(feature = "testing")]
        fn last_path(self: &MockRestoreFixture) -> String;
        #[cfg(feature = "testing")]
        fn last_has_version(self: &MockRestoreFixture) -> bool;
        #[cfg(feature = "testing")]
        fn last_version(self: &MockRestoreFixture) -> String;
        #[cfg(feature = "testing")]
        fn last_if_not_exists(self: &MockRestoreFixture) -> bool;
        #[cfg(feature = "testing")]
        type MockComposeFixture;
        #[cfg(feature = "testing")]
        #[allow(clippy::too_many_arguments)]
        fn new_test_compose_fixture(
            cap_compose: bool,
            cap_user_metadata: bool,
            cap_if_match: bool,
            cap_if_none_match: bool,
            cap_if_version_match: bool,
            cap_if_version_not_match: bool,
            cap_if_not_exists: bool,
            cap_source_version: bool,
            cap_source_if_match: bool,
        ) -> Result<Box<MockComposeFixture>>;
        #[cfg(feature = "testing")]
        fn take_operator(self: &mut MockComposeFixture) -> Result<*mut Operator>;
        #[cfg(feature = "testing")]
        fn set_error(self: &MockComposeFixture, kind: &str, message: &str) -> Result<()>;
        #[cfg(feature = "testing")]
        fn clear_error(self: &MockComposeFixture);
        #[cfg(feature = "testing")]
        fn set_response_metadata(
            self: &MockComposeFixture,
            content_length: u64,
            etag: &str,
            version: &str,
        );
        #[cfg(feature = "testing")]
        fn call_count(self: &MockComposeFixture) -> u64;
        #[cfg(feature = "testing")]
        fn last_target(self: &MockComposeFixture) -> String;
        #[cfg(feature = "testing")]
        fn last_has_option(self: &MockComposeFixture, field: &str) -> bool;
        #[cfg(feature = "testing")]
        fn last_option(self: &MockComposeFixture, field: &str) -> String;
        #[cfg(feature = "testing")]
        fn last_user_metadata(self: &MockComposeFixture) -> Vec<HashMapValue>;
        #[cfg(feature = "testing")]
        fn last_if_not_exists(self: &MockComposeFixture) -> bool;
        #[cfg(feature = "testing")]
        fn last_concurrent(self: &MockComposeFixture) -> usize;
        #[cfg(feature = "testing")]
        fn last_source_count(self: &MockComposeFixture) -> usize;
        #[cfg(feature = "testing")]
        fn last_source_path(self: &MockComposeFixture, index: usize) -> String;
        #[cfg(feature = "testing")]
        fn last_source_has_version(self: &MockComposeFixture, index: usize) -> bool;
        #[cfg(feature = "testing")]
        fn last_source_version(self: &MockComposeFixture, index: usize) -> String;
        #[cfg(feature = "testing")]
        fn last_source_has_if_match(self: &MockComposeFixture, index: usize) -> bool;
        #[cfg(feature = "testing")]
        fn last_source_if_match(self: &MockComposeFixture, index: usize) -> String;
    }
}

pub struct Operator(od::blocking::Operator);

fn into_blocking_operator(op: od::Operator) -> Result<Operator> {
    let runtime =
        tokio::runtime::Handle::try_current().unwrap_or_else(|_| RUNTIME.handle().clone());
    let _guard = runtime.enter();
    Ok(Operator(od::blocking::Operator::new(op)?))
}

fn layer_builder_new() -> Box<LayerBuilder> {
    Box::new(LayerBuilder::new())
}

fn new_operator(
    scheme: &str,
    configs: Vec<ffi::HashMapValue>,
    layers: &LayerBuilder,
) -> Result<*mut Operator> {
    let map: HashMap<String, String> = configs
        .into_iter()
        .map(|value| (value.key, value.value))
        .collect();

    od::install_default();

    let op = od::Operator::via_iter(scheme, map)?;
    let op = layers.apply(op);
    let op = into_blocking_operator(op)?;

    let op = Box::into_raw(Box::new(op));

    Ok(op)
}

#[cfg(feature = "testing")]
fn new_test_operator_with_capability_overrides(
    scheme: &str,
    configs: Vec<ffi::HashMapValue>,
    layers: &LayerBuilder,
    capability_overrides: &str,
) -> Result<*mut Operator> {
    test_support::new_operator_with_capability_overrides(
        scheme,
        configs,
        layers,
        capability_overrides,
    )
}

#[cfg(feature = "testing")]
fn test_cleanup_path_versions(op: &Operator, path: &str) -> Result<()> {
    test_support::cleanup_path_versions(op, path)
}

#[cfg(feature = "testing")]
fn new_test_hanging_operator(layers: &LayerBuilder) -> Result<*mut Operator> {
    test_support::new_hanging_operator(layers)
}

#[cfg(feature = "testing")]
fn new_test_retryable_operator(layers: &LayerBuilder) -> Result<*mut Operator> {
    test_support::new_retryable_operator(layers)
}

#[cfg(feature = "testing")]
fn test_retryable_attempt_count() -> u64 {
    test_support::retryable_attempt_count() as u64
}

#[cfg(feature = "testing")]
fn new_test_content_language_operator(path: &str, content_language: &str) -> Result<*mut Operator> {
    test_support::new_content_language_operator(path, content_language)
}

#[cfg(feature = "testing")]
fn new_test_flaky_deleter_fixture(
    fail_delete_times: u64,
    fail_close_times: u64,
) -> Result<Box<FlakyDeleterFixture>> {
    test_support::new_flaky_deleter_fixture(fail_delete_times, fail_close_times)
}

#[cfg(feature = "testing")]
fn new_test_restore_fixture(
    cap_restore: bool,
    cap_restore_with_version: bool,
    cap_restore_with_if_not_exists: bool,
) -> Result<Box<MockRestoreFixture>> {
    test_support::new_restore_fixture(
        cap_restore,
        cap_restore_with_version,
        cap_restore_with_if_not_exists,
    )
}

#[cfg(feature = "testing")]
#[allow(clippy::too_many_arguments)]
fn new_test_compose_fixture(
    cap_compose: bool,
    cap_user_metadata: bool,
    cap_if_match: bool,
    cap_if_none_match: bool,
    cap_if_version_match: bool,
    cap_if_version_not_match: bool,
    cap_if_not_exists: bool,
    cap_source_version: bool,
    cap_source_if_match: bool,
) -> Result<Box<MockComposeFixture>> {
    test_support::new_compose_fixture(
        cap_compose,
        cap_user_metadata,
        cap_if_match,
        cap_if_none_match,
        cap_if_version_match,
        cap_if_version_not_match,
        cap_if_not_exists,
        cap_source_version,
        cap_source_if_match,
    )
}

unsafe fn delete_operator(op: *mut Operator) {
    if !op.is_null() {
        unsafe {
            drop(Box::from_raw(op));
        }
    }
}

unsafe fn delete_reader(reader: *mut Reader) {
    if !reader.is_null() {
        unsafe {
            drop(Box::from_raw(reader));
        }
    }
}

unsafe fn delete_writer(writer: *mut Writer) {
    if !writer.is_null() {
        unsafe {
            drop(Box::from_raw(writer));
        }
    }
}

unsafe fn delete_lister(lister: *mut Lister) {
    if !lister.is_null() {
        unsafe {
            drop(Box::from_raw(lister));
        }
    }
}

unsafe fn delete_deleter(deleter: *mut Deleter) {
    if !deleter.is_null() {
        unsafe {
            drop(Box::from_raw(deleter));
        }
    }
}

impl Operator {
    fn read(&self, path: &str) -> Result<Vec<u8>> {
        Ok(self.0.read(path)?.to_vec())
    }

    fn read_options(&self, path: &str, opts: ffi::FfiReadOptions) -> Result<Vec<u8>> {
        Ok(self.0.read_options(path, opts.try_into()?)?.to_vec())
    }

    fn write(&self, path: &str, bs: &[u8]) -> Result<()> {
        Ok(self.0.write(path, bs.to_vec()).map(|_| ())?)
    }

    fn write_options(&self, path: &str, bs: &[u8], opts: ffi::FfiWriteOptions) -> Result<()> {
        Ok(self
            .0
            .write_options(path, bs.to_vec(), opts.try_into()?)
            .map(|_| ())?)
    }

    fn exists(&self, path: &str) -> Result<bool> {
        Ok(self.0.exists(path)?)
    }

    fn create_dir(&self, path: &str) -> Result<()> {
        Ok(self.0.create_dir(path)?)
    }

    fn copy(&self, src: &str, dst: &str) -> Result<()> {
        self.0.copy(src, dst)?;
        Ok(())
    }

    fn copy_options(&self, src: &str, dst: &str, opts: ffi::FfiCopyOptions) -> Result<()> {
        self.0.copy_options(src, dst, opts.into())?;
        Ok(())
    }

    fn compose(&self, sources: Vec<String>, target: &str) -> Result<ffi::Metadata> {
        Ok(self.0.compose(sources, target)?.into())
    }

    fn compose_options(
        &self,
        sources: Vec<String>,
        target: &str,
        opts: ffi::FfiComposeOptions,
    ) -> Result<ffi::Metadata> {
        Ok(self.0.compose_options(sources, target, opts.into())?.into())
    }

    fn compose_sources(
        &self,
        sources: Vec<ffi::ComposeSource>,
        target: &str,
    ) -> Result<ffi::Metadata> {
        let inputs = sources.into_iter().map(|source| {
            (
                source.path,
                od::options::ComposeSourceOptions::from(source.options),
            )
        });
        Ok(self.0.compose(inputs, target)?.into())
    }

    fn compose_sources_options(
        &self,
        sources: Vec<ffi::ComposeSource>,
        target: &str,
        opts: ffi::FfiComposeOptions,
    ) -> Result<ffi::Metadata> {
        let inputs = sources.into_iter().map(|source| {
            (
                source.path,
                od::options::ComposeSourceOptions::from(source.options),
            )
        });
        Ok(self.0.compose_options(inputs, target, opts.into())?.into())
    }

    fn rename(&self, src: &str, dst: &str) -> Result<()> {
        Ok(self.0.rename(src, dst)?)
    }

    fn rename_options(&self, src: &str, dst: &str, opts: ffi::FfiRenameOptions) -> Result<()> {
        Ok(self.0.rename_options(src, dst, opts.into())?)
    }

    fn restore(&self, path: &str) -> Result<()> {
        Ok(self.0.restore(path)?)
    }

    fn restore_options(&self, path: &str, opts: ffi::FfiRestoreOptions) -> Result<()> {
        Ok(self.0.restore_options(path, opts.into())?)
    }

    // We can't name it to delete because it's a keyword in C++
    fn remove(&self, path: &str) -> Result<()> {
        Ok(self.0.delete(path)?)
    }

    fn remove_options(&self, path: &str, opts: ffi::FfiDeleteOptions) -> Result<()> {
        Ok(self.0.delete_options(path, opts.into())?)
    }

    fn stat(&self, path: &str) -> Result<ffi::Metadata> {
        Ok(self.0.stat(path)?.into())
    }

    fn stat_options(&self, path: &str, opts: ffi::FfiStatOptions) -> Result<ffi::Metadata> {
        Ok(self.0.stat_options(path, opts.try_into()?)?.into())
    }

    fn list(&self, path: &str) -> Result<Vec<ffi::Entry>> {
        Ok(self.0.list(path)?.into_iter().map(Into::into).collect())
    }

    fn list_options(&self, path: &str, opts: ffi::FfiListOptions) -> Result<Vec<ffi::Entry>> {
        Ok(self
            .0
            .list_options(path, opts.into())?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    fn reader(&self, path: &str) -> Result<*mut Reader> {
        let meta = self.0.stat(path)?;
        if meta.is_dir() {
            return Err(self.reader_directory_error(path).into());
        }
        let reader = Box::into_raw(Box::new(Reader::new(
            self.0.reader(path)?,
            meta.content_length(),
        )));
        Ok(reader)
    }

    fn reader_options(&self, path: &str, opts: ffi::FfiReaderOptions) -> Result<*mut Reader> {
        let opts: od::options::ReaderOptions = opts.try_into()?;
        let content_length = match opts.content_length_hint {
            Some(v) => v,
            None => {
                let mut stat_opts = od::options::StatOptions::default();
                stat_opts.version = opts.version.clone();
                stat_opts.if_match = opts.if_match.clone();
                stat_opts.if_none_match = opts.if_none_match.clone();
                stat_opts.if_version_match = opts.if_version_match.clone();
                stat_opts.if_version_not_match = opts.if_version_not_match.clone();
                stat_opts.if_modified_since = opts.if_modified_since;
                stat_opts.if_unmodified_since = opts.if_unmodified_since;
                let meta = self.0.stat_options(path, stat_opts)?;
                if meta.is_dir() {
                    return Err(self.reader_directory_error(path).into());
                }
                meta.content_length()
            }
        };
        let reader = Box::into_raw(Box::new(Reader::new(
            self.0.reader_options(path, opts)?,
            content_length,
        )));
        Ok(reader)
    }

    fn reader_directory_error(&self, path: &str) -> od::Error {
        od::Error::new(od::ErrorKind::IsADirectory, "read path is a directory")
            .with_operation("Operator::reader")
            .with_context("service", self.0.info().scheme())
            .with_context("path", od::raw::normalize_path(path))
    }

    fn lister(&self, path: &str) -> Result<*mut Lister> {
        let lister = Box::into_raw(Box::new(Lister(self.0.lister(path)?)));
        Ok(lister)
    }

    fn lister_options(&self, path: &str, opts: ffi::FfiListOptions) -> Result<*mut Lister> {
        let lister = Box::into_raw(Box::new(Lister(self.0.lister_options(path, opts.into())?)));
        Ok(lister)
    }

    fn writer(&self, path: &str) -> Result<*mut Writer> {
        let writer = Box::into_raw(Box::new(Writer(self.0.writer(path)?)));
        Ok(writer)
    }

    fn writer_options(&self, path: &str, opts: ffi::FfiWriteOptions) -> Result<*mut Writer> {
        let writer = Box::into_raw(Box::new(Writer(
            self.0.writer_options(path, opts.try_into()?)?,
        )));
        Ok(writer)
    }

    fn deleter(&self) -> Result<*mut Deleter> {
        let deleter = Box::into_raw(Box::new(Deleter(self.0.deleter()?)));
        Ok(deleter)
    }

    fn deleter_options(&self, opts: ffi::FfiDeleterOptions) -> Result<*mut Deleter> {
        let deleter = Box::into_raw(Box::new(Deleter(self.0.deleter_options(opts.into())?)));
        Ok(deleter)
    }

    fn info(&self) -> Result<capability::ffi::Capability> {
        Ok(self.0.info().capability().into())
    }

    fn hints(&self) -> Result<capability::ffi::Hints> {
        Ok(self.0.info().hints().into())
    }
}
