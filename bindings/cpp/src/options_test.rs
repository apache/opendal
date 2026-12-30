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

//! The generated `ListOptions`, `StatOptions`, `DeleteOptions`,
//! `ReadOptions`, `ReaderOptions`, `WriteOptions`, `CopyOptions`,
//! `RenameOptions`, `DeleterOptions`, `RestoreOptions`,
//! `ComposeSourceOptions`, and `ComposeOptions` conversions in `options.rs`
//! carry every bridge field to the core field of the same name, and absent
//! values stay absent.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use opendal::BytesRange;
use opendal::Capability;
use opendal::Checksum;
use opendal::ChecksumAlgo;
use opendal::Error;
use opendal::ErrorKind;
use opendal::Hints;
use opendal::MetadataBuilder;
use opendal::OperationContext;
use opendal::Timestamp;
use opendal::options::ComposeOptions;
use opendal::options::ComposeSourceOptions;
use opendal::options::CopyOptions;
use opendal::options::DeleteOptions;
use opendal::options::DeleterOptions;
use opendal::options::ListOptions;
use opendal::options::ReadOptions;
use opendal::options::ReaderOptions;
use opendal::options::RenameOptions;
use opendal::options::RestoreOptions;
use opendal::options::StatOptions;
use opendal::options::WriteOptions;
use opendal::raw::{
    OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite, RpCreateDir,
    RpPresign, RpRename, RpStat, Service, ServiceInfo,
};

use crate::options::ffi;

fn bridge_list_options(limit: Option<usize>, start_after: Option<&str>) -> ffi::FfiListOptions {
    ffi::FfiListOptions {
        limit: ffi::OptionalUsize {
            has_value: limit.is_some(),
            value: limit.unwrap_or(7),
        },
        start_after: ffi::OptionalString {
            has_value: start_after.is_some(),
            value: start_after.unwrap_or("ignored").to_string(),
        },
        recursive: false,
        versions: false,
        deleted: false,
    }
}

#[test]
fn test_list_options_carry_every_field() {
    let opts = ffi::FfiListOptions {
        recursive: true,
        versions: true,
        deleted: true,
        ..bridge_list_options(Some(16), Some("start_after"))
    };

    let mut expected = ListOptions::default();
    expected.limit = Some(16);
    expected.start_after = Some("start_after".to_string());
    expected.recursive = true;
    expected.versions = true;
    expected.deleted = true;
    assert_eq!(ListOptions::from(opts), expected);
}

#[test]
fn test_list_options_keep_explicit_zero_limit() {
    let opts = bridge_list_options(Some(0), None);

    assert_eq!(ListOptions::from(opts).limit, Some(0));
}

#[test]
fn test_list_options_keep_absent_values_absent() {
    // C++ sends a value behind `has_value == false`; it must not reach core.
    let opts = bridge_list_options(None, None);

    assert_eq!(ListOptions::from(opts), ListOptions::default());
}

fn bridge_string(value: Option<&str>) -> ffi::OptionalString {
    ffi::OptionalString {
        has_value: value.is_some(),
        value: value.unwrap_or("ignored").to_string(),
    }
}

fn bridge_timestamp(value: Option<(i64, u32)>) -> ffi::OptionalTimestamp {
    let (seconds, nanoseconds) = value.unwrap_or((7, 7));
    ffi::OptionalTimestamp {
        has_value: value.is_some(),
        seconds,
        nanoseconds,
    }
}

fn absent_stat_options() -> ffi::FfiStatOptions {
    ffi::FfiStatOptions {
        version: bridge_string(None),
        if_match: bridge_string(None),
        if_none_match: bridge_string(None),
        if_modified_since: bridge_timestamp(None),
        if_unmodified_since: bridge_timestamp(None),
        override_content_type: bridge_string(None),
        override_cache_control: bridge_string(None),
        override_content_disposition: bridge_string(None),
        if_version_match: bridge_string(None),
        if_version_not_match: bridge_string(None),
        checksum: false,
    }
}

#[test]
fn test_stat_options_carry_every_field() {
    let opts = ffi::FfiStatOptions {
        version: bridge_string(Some("version")),
        if_match: bridge_string(Some("if_match")),
        if_none_match: bridge_string(Some("if_none_match")),
        if_modified_since: bridge_timestamp(Some((1_700_000_000, 250_000))),
        if_unmodified_since: bridge_timestamp(Some((-1, 999_999_000))),
        override_content_type: bridge_string(Some("override_content_type")),
        override_cache_control: bridge_string(Some("override_cache_control")),
        override_content_disposition: bridge_string(Some("override_content_disposition")),
        if_version_match: bridge_string(Some("if_version_match")),
        if_version_not_match: bridge_string(Some("if_version_not_match")),
        checksum: true,
    };

    let mut expected = StatOptions::default();
    expected.version = Some("version".to_string());
    expected.if_match = Some("if_match".to_string());
    expected.if_none_match = Some("if_none_match".to_string());
    expected.if_modified_since = Some(Timestamp::new(1_700_000_000, 250_000).unwrap());
    expected.if_unmodified_since = Some(Timestamp::new(-1, 999_999_000).unwrap());
    expected.override_content_type = Some("override_content_type".to_string());
    expected.override_cache_control = Some("override_cache_control".to_string());
    expected.override_content_disposition = Some("override_content_disposition".to_string());
    expected.if_version_match = Some("if_version_match".to_string());
    expected.if_version_not_match = Some("if_version_not_match".to_string());
    expected.checksum = true;
    assert_eq!(StatOptions::try_from(opts).unwrap(), expected);
}

#[derive(Debug, Default)]
struct RecordedStatCall {
    path: String,
    if_version_match: Option<String>,
    if_version_not_match: Option<String>,
    checksum: bool,
}

#[derive(Debug, Clone)]
struct RecordingStatService {
    capability: Capability,
    calls: Arc<Mutex<Vec<RecordedStatCall>>>,
}

impl Service for RecordingStatService {
    type Reader = ();
    type Writer = ();
    type Lister = ();
    type Deleter = ();
    type Copier = ();
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        ServiceInfo::with_scheme("mock-stat")
    }

    fn capability(&self) -> Capability {
        self.capability
    }

    fn hints(&self) -> Hints {
        Hints::new()
    }

    async fn create_dir(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpCreateDir,
    ) -> opendal::Result<RpCreateDir> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn read(&self, _: &OperationContext, _: &str, _: OpRead) -> opendal::Result<Self::Reader> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn write(&self, _: &OperationContext, _: &str, _: OpWrite) -> opendal::Result<Self::Writer> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn delete(&self, _: &OperationContext) -> opendal::Result<Self::Deleter> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn list(&self, _: &OperationContext, _: &str, _: OpList) -> opendal::Result<Self::Lister> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    fn copy(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpCopy,
    ) -> opendal::Result<Self::Copier> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn rename(
        &self,
        _: &OperationContext,
        _: &str,
        _: &str,
        _: OpRename,
    ) -> opendal::Result<RpRename> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn presign(
        &self,
        _: &OperationContext,
        _: &str,
        _: OpPresign,
    ) -> opendal::Result<RpPresign> {
        Err(Error::new(
            ErrorKind::Unsupported,
            "operation is not supported",
        ))
    }

    async fn stat(
        &self,
        _: &OperationContext,
        path: &str,
        args: OpStat,
    ) -> opendal::Result<RpStat> {
        let checksum_requested = args.checksum();
        self.calls.lock().unwrap().push(RecordedStatCall {
            path: path.to_string(),
            if_version_match: args.if_version_match().map(str::to_owned),
            if_version_not_match: args.if_version_not_match().map(str::to_owned),
            checksum: checksum_requested,
        });
        let mut builder = MetadataBuilder::file(12);
        builder.version("v2");
        if checksum_requested {
            builder.checksum(Checksum::new(
                ChecksumAlgo::Crc32c,
                [0xe3, 0x06, 0x92, 0x83],
            ));
        }
        Ok(RpStat::new(builder.build()))
    }
}

#[test]
fn test_operator_stat_options_forwards_version_conditions_and_checksum() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let service = RecordingStatService {
        capability: Capability::new()
            .with_stat(true)
            .with_stat_with_if_version_match(true)
            .with_stat_with_if_version_not_match(true),
        calls: calls.clone(),
    };
    let op = opendal::Operator::from_parts(OperationContext::default(), Arc::new(service));
    let op = crate::into_blocking_operator(op).unwrap();

    let default_meta = op
        .stat_options("manifest.bin", absent_stat_options())
        .unwrap();
    assert!(!default_meta.checksum.has_value);

    let full_meta = op
        .stat_options(
            "manifest.bin",
            ffi::FfiStatOptions {
                if_version_match: bridge_string(Some("v2")),
                if_version_not_match: bridge_string(Some("v1")),
                checksum: true,
                ..absent_stat_options()
            },
        )
        .unwrap();
    assert!(full_meta.checksum.has_value);
    assert_eq!(full_meta.checksum.algorithm, "crc32c");
    assert_eq!(full_meta.checksum.digest, vec![0xe3, 0x06, 0x92, 0x83]);

    let recorded = calls.lock().unwrap();
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].path, "manifest.bin");
    assert_eq!(recorded[0].if_version_match, None);
    assert_eq!(recorded[0].if_version_not_match, None);
    assert!(!recorded[0].checksum);
    assert_eq!(recorded[1].path, "manifest.bin");
    assert_eq!(recorded[1].if_version_match.as_deref(), Some("v2"));
    assert_eq!(recorded[1].if_version_not_match.as_deref(), Some("v1"));
    assert!(recorded[1].checksum);
}

#[test]
fn test_operator_stat_options_rejects_unsupported_version_conditions() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let service = RecordingStatService {
        capability: Capability::new().with_stat(true),
        calls: calls.clone(),
    };
    let op = opendal::Operator::from_parts(OperationContext::default(), Arc::new(service));
    let op = crate::into_blocking_operator(op).unwrap();

    for (name, opts) in [
        (
            "if_version_match",
            ffi::FfiStatOptions {
                if_version_match: bridge_string(Some("v2")),
                ..absent_stat_options()
            },
        ),
        (
            "if_version_not_match",
            ffi::FfiStatOptions {
                if_version_not_match: bridge_string(Some("v1")),
                ..absent_stat_options()
            },
        ),
    ] {
        let Err(err) = op.stat_options("manifest.bin", opts) else {
            panic!("{name} should fail with Unsupported");
        };
        let msg = err.to_string();
        assert!(msg.starts_with("Unsupported"), "{name}: {msg}");
        assert!(msg.contains(name), "{name}: {msg}");
    }
    assert!(calls.lock().unwrap().is_empty());
}

#[test]
fn test_stat_options_keep_absent_values_absent() {
    // C++ sends a value behind `has_value == false`; it must not reach core.
    assert_eq!(
        StatOptions::try_from(absent_stat_options()).unwrap(),
        StatOptions::default()
    );
}

#[test]
fn test_stat_options_reject_out_of_range_timestamps() {
    // The stat fails before reaching the service, as it did on `main`.
    for opts in [
        ffi::FfiStatOptions {
            if_modified_since: bridge_timestamp(Some((i64::MAX, 0))),
            ..absent_stat_options()
        },
        ffi::FfiStatOptions {
            if_unmodified_since: bridge_timestamp(Some((i64::MAX, 0))),
            ..absent_stat_options()
        },
    ] {
        let err = StatOptions::try_from(opts).unwrap_err();
        assert_eq!(err.kind(), opendal::ErrorKind::Unexpected);
        assert!(
            err.to_string()
                .contains("create timestamp from '9223372036854775807' seconds"),
            "{err}"
        );
    }
}

#[test]
fn test_delete_options_carry_every_field() {
    let opts = ffi::FfiDeleteOptions {
        version: bridge_string(Some("version")),
        recursive: true,
    };

    // The conditions that C++ does not expose stay unset, as on `main`.
    let mut expected = DeleteOptions::default();
    expected.version = Some("version".to_string());
    expected.recursive = true;
    assert_eq!(DeleteOptions::from(opts), expected);
}

#[test]
fn test_delete_options_keep_absent_values_absent() {
    // C++ sends a value behind `has_value == false`; it must not reach core.
    let opts = ffi::FfiDeleteOptions {
        version: bridge_string(None),
        recursive: false,
    };

    assert_eq!(DeleteOptions::from(opts), DeleteOptions::default());
}

fn bridge_usize(value: Option<usize>) -> ffi::OptionalUsize {
    ffi::OptionalUsize {
        has_value: value.is_some(),
        value: value.unwrap_or(7),
    }
}

fn bridge_u64(value: Option<u64>) -> ffi::OptionalU64 {
    ffi::OptionalU64 {
        has_value: value.is_some(),
        value: value.unwrap_or(7),
    }
}

/// A C++ `ReadRange` with `ReadRange::Type` `kind`.
fn bridge_range(kind: u8, start: u64, end: u64) -> ffi::FfiBytesRange {
    ffi::FfiBytesRange { kind, start, end }
}

fn absent_read_options() -> ffi::FfiReadOptions {
    ffi::FfiReadOptions {
        // `ReadRange::Full()` sends its zero `start` and `end`.
        range: bridge_range(0, 0, 0),
        version: bridge_string(None),
        if_match: bridge_string(None),
        if_none_match: bridge_string(None),
        if_modified_since: bridge_timestamp(None),
        if_unmodified_since: bridge_timestamp(None),
        content_length_hint: bridge_u64(None),
        concurrent: 0,
        chunk: bridge_usize(None),
        override_content_type: bridge_string(None),
        override_cache_control: bridge_string(None),
        override_content_disposition: bridge_string(None),
    }
}

#[test]
fn test_read_options_carry_every_field() {
    let opts = ffi::FfiReadOptions {
        range: bridge_range(2, 3, 10),
        version: bridge_string(Some("version")),
        if_match: bridge_string(Some("if_match")),
        if_none_match: bridge_string(Some("if_none_match")),
        if_modified_since: bridge_timestamp(Some((1_700_000_000, 250_000))),
        if_unmodified_since: bridge_timestamp(Some((-1, 999_999_000))),
        content_length_hint: bridge_u64(Some(u64::MAX)),
        concurrent: 4,
        chunk: bridge_usize(Some(16)),
        override_content_type: bridge_string(Some("override_content_type")),
        override_cache_control: bridge_string(Some("override_cache_control")),
        override_content_disposition: bridge_string(Some("override_content_disposition")),
    };

    // The options that C++ does not expose keep their core defaults, as on
    // `main`.
    let mut expected = ReadOptions::default();
    expected.range = BytesRange::new(3, Some(7));
    expected.version = Some("version".to_string());
    expected.if_match = Some("if_match".to_string());
    expected.if_none_match = Some("if_none_match".to_string());
    expected.if_modified_since = Some(Timestamp::new(1_700_000_000, 250_000).unwrap());
    expected.if_unmodified_since = Some(Timestamp::new(-1, 999_999_000).unwrap());
    expected.content_length_hint = Some(u64::MAX);
    expected.concurrent = 4;
    expected.chunk = Some(16);
    expected.override_content_type = Some("override_content_type".to_string());
    expected.override_cache_control = Some("override_cache_control".to_string());
    expected.override_content_disposition = Some("override_content_disposition".to_string());
    assert_eq!(ReadOptions::try_from(opts).unwrap(), expected);
}

#[test]
fn test_read_options_convert_each_range_type() {
    // `(ReadRange::Type, start, end)` and the core range that `main` sent.
    for (kind, start, end, expected) in [
        (0, 3, 10, BytesRange::default()),
        (1, 3, 10, BytesRange::new(3, None)),
        (2, 3, 10, BytesRange::new(3, Some(7))),
        // An `end` before `start` reads nothing.
        (2, 10, 3, BytesRange::new(10, Some(0))),
        (3, 3, 10, BytesRange::suffix(10)),
        // A type that C++ does not declare reads the whole file.
        (4, 3, 10, BytesRange::default()),
        (u8::MAX, 3, 10, BytesRange::default()),
    ] {
        let opts = ffi::FfiReadOptions {
            range: bridge_range(kind, start, end),
            ..absent_read_options()
        };
        assert_eq!(
            ReadOptions::try_from(opts).unwrap().range,
            expected,
            "kind {kind}"
        );
    }
}

#[test]
fn test_read_options_keep_explicit_zeros() {
    let opts = ffi::FfiReadOptions {
        content_length_hint: bridge_u64(Some(0)),
        chunk: bridge_usize(Some(0)),
        ..absent_read_options()
    };

    let options = ReadOptions::try_from(opts).unwrap();
    assert_eq!(options.content_length_hint, Some(0));
    assert_eq!(options.chunk, Some(0));
}

#[test]
fn test_read_options_keep_absent_values_absent() {
    // C++ sends a value behind `has_value == false`; it must not reach core.
    assert_eq!(
        ReadOptions::try_from(absent_read_options()).unwrap(),
        ReadOptions::default()
    );
}

#[test]
fn test_read_options_reject_out_of_range_timestamps() {
    // The read fails before reaching the service, as it did on `main`.
    for opts in [
        ffi::FfiReadOptions {
            if_modified_since: bridge_timestamp(Some((i64::MAX, 0))),
            ..absent_read_options()
        },
        ffi::FfiReadOptions {
            if_unmodified_since: bridge_timestamp(Some((i64::MAX, 0))),
            ..absent_read_options()
        },
    ] {
        let err = ReadOptions::try_from(opts).unwrap_err();
        assert_eq!(err.kind(), opendal::ErrorKind::Unexpected);
        assert!(
            err.to_string()
                .contains("create timestamp from '9223372036854775807' seconds"),
            "{err}"
        );
    }
}

fn absent_reader_options() -> ffi::FfiReaderOptions {
    ffi::FfiReaderOptions {
        version: bridge_string(None),
        if_match: bridge_string(None),
        if_none_match: bridge_string(None),
        if_modified_since: bridge_timestamp(None),
        if_unmodified_since: bridge_timestamp(None),
        content_length_hint: bridge_u64(None),
        concurrent: 0,
        chunk: bridge_usize(None),
        prefetch: 0,
    }
}

#[test]
fn test_reader_options_carry_every_field() {
    let opts = ffi::FfiReaderOptions {
        version: bridge_string(Some("version")),
        if_match: bridge_string(Some("if_match")),
        if_none_match: bridge_string(Some("if_none_match")),
        if_modified_since: bridge_timestamp(Some((1_700_000_000, 250_000))),
        if_unmodified_since: bridge_timestamp(Some((-1, 999_999_000))),
        content_length_hint: bridge_u64(Some(u64::MAX)),
        concurrent: 4,
        chunk: bridge_usize(Some(16)),
        prefetch: 8,
    };

    // The options that C++ does not expose keep their core defaults, as on
    // `main`.
    let mut expected = ReaderOptions::default();
    expected.version = Some("version".to_string());
    expected.if_match = Some("if_match".to_string());
    expected.if_none_match = Some("if_none_match".to_string());
    expected.if_modified_since = Some(Timestamp::new(1_700_000_000, 250_000).unwrap());
    expected.if_unmodified_since = Some(Timestamp::new(-1, 999_999_000).unwrap());
    expected.content_length_hint = Some(u64::MAX);
    expected.concurrent = 4;
    expected.chunk = Some(16);
    expected.prefetch = 8;
    assert_eq!(ReaderOptions::try_from(opts).unwrap(), expected);
}

#[test]
fn test_reader_options_keep_explicit_zeros() {
    let opts = ffi::FfiReaderOptions {
        content_length_hint: bridge_u64(Some(0)),
        chunk: bridge_usize(Some(0)),
        ..absent_reader_options()
    };

    let options = ReaderOptions::try_from(opts).unwrap();
    assert_eq!(options.content_length_hint, Some(0));
    assert_eq!(options.chunk, Some(0));
}

#[test]
fn test_reader_options_keep_absent_values_absent() {
    // C++ sends a value behind `has_value == false`; it must not reach core.
    assert_eq!(
        ReaderOptions::try_from(absent_reader_options()).unwrap(),
        ReaderOptions::default()
    );
}

#[test]
fn test_reader_options_reject_out_of_range_timestamps() {
    // Creating the reader fails before the stat, as it did on `main`.
    for opts in [
        ffi::FfiReaderOptions {
            if_modified_since: bridge_timestamp(Some((i64::MAX, 0))),
            ..absent_reader_options()
        },
        ffi::FfiReaderOptions {
            if_unmodified_since: bridge_timestamp(Some((i64::MAX, 0))),
            ..absent_reader_options()
        },
    ] {
        let err = ReaderOptions::try_from(opts).unwrap_err();
        assert_eq!(err.kind(), opendal::ErrorKind::Unexpected);
        assert!(
            err.to_string()
                .contains("create timestamp from '9223372036854775807' seconds"),
            "{err}"
        );
    }
}

fn bridge_string_map(entries: Option<&[(&str, &str)]>) -> ffi::OptionalStringMap {
    ffi::OptionalStringMap {
        has_value: entries.is_some(),
        value: entries
            .unwrap_or(&[("ignored", "ignored")])
            .iter()
            .map(|&(key, value)| ffi::HashMapValue {
                key: key.to_string(),
                value: value.to_string(),
            })
            .collect(),
    }
}

fn absent_write_options() -> ffi::FfiWriteOptions {
    ffi::FfiWriteOptions {
        append: false,
        cache_control: bridge_string(None),
        content_type: bridge_string(None),
        content_disposition: bridge_string(None),
        content_encoding: bridge_string(None),
        user_metadata: bridge_string_map(None),
        if_match: bridge_string(None),
        if_none_match: bridge_string(None),
        if_not_exists: false,
        concurrent: 0,
        chunk: bridge_usize(None),
    }
}

#[test]
fn test_write_options_carry_every_field() {
    let opts = ffi::FfiWriteOptions {
        append: true,
        cache_control: bridge_string(Some("cache_control")),
        content_type: bridge_string(Some("content_type")),
        content_disposition: bridge_string(Some("content_disposition")),
        content_encoding: bridge_string(Some("content_encoding")),
        user_metadata: bridge_string_map(Some(&[("owner", "cpp"), ("Key", "Value")])),
        if_match: bridge_string(Some("if_match")),
        if_none_match: bridge_string(Some("if_none_match")),
        if_not_exists: true,
        concurrent: 4,
        chunk: bridge_usize(Some(16)),
    };

    // The options that C++ does not expose keep their core defaults, as on
    // `main`.
    let mut expected = WriteOptions::default();
    expected.append = true;
    expected.cache_control = Some("cache_control".to_string());
    expected.content_type = Some("content_type".to_string());
    expected.content_disposition = Some("content_disposition".to_string());
    expected.content_encoding = Some("content_encoding".to_string());
    expected.user_metadata = Some(HashMap::from([
        ("owner".to_string(), "cpp".to_string()),
        ("Key".to_string(), "Value".to_string()),
    ]));
    expected.if_match = Some("if_match".to_string());
    expected.if_none_match = Some("if_none_match".to_string());
    expected.if_not_exists = true;
    expected.concurrent = 4;
    expected.chunk = Some(16);
    assert_eq!(WriteOptions::from(opts), expected);
}

#[test]
fn test_write_options_keep_explicit_empty_values() {
    // An empty map and a zero chunk are set values, as on `main`.
    let opts = ffi::FfiWriteOptions {
        user_metadata: bridge_string_map(Some(&[])),
        chunk: bridge_usize(Some(0)),
        ..absent_write_options()
    };

    let options = WriteOptions::from(opts);
    assert_eq!(options.user_metadata, Some(HashMap::new()));
    assert_eq!(options.chunk, Some(0));
}

#[test]
fn test_write_options_keep_absent_values_absent() {
    // C++ sends a value behind `has_value == false`; it must not reach core.
    assert_eq!(
        WriteOptions::from(absent_write_options()),
        WriteOptions::default()
    );
}

fn absent_copy_options() -> ffi::FfiCopyOptions {
    ffi::FfiCopyOptions {
        if_not_exists: false,
        if_match: bridge_string(None),
        source_version: bridge_string(None),
        source_content_length_hint: bridge_u64(None),
        concurrent: 0,
        chunk: bridge_usize(None),
        replace_metadata: false,
    }
}

#[test]
fn test_copy_options_carry_every_field() {
    let opts = ffi::FfiCopyOptions {
        if_not_exists: true,
        if_match: bridge_string(Some("if_match")),
        source_version: bridge_string(Some("source_version")),
        source_content_length_hint: bridge_u64(Some(1024)),
        concurrent: 4,
        chunk: bridge_usize(Some(16)),
        replace_metadata: true,
    };

    // The options that C++ does not expose keep their core defaults.
    let mut expected = CopyOptions::default();
    expected.if_not_exists = true;
    expected.if_match = Some("if_match".to_string());
    expected.source_version = Some("source_version".to_string());
    expected.source_content_length_hint = Some(1024);
    expected.concurrent = 4;
    expected.chunk = Some(16);
    expected.replace_metadata = true;
    assert_eq!(CopyOptions::from(opts), expected);
}

#[test]
fn test_copy_options_keep_explicit_zeros() {
    let opts = ffi::FfiCopyOptions {
        source_content_length_hint: bridge_u64(Some(0)),
        chunk: bridge_usize(Some(0)),
        ..absent_copy_options()
    };

    let options = CopyOptions::from(opts);
    assert_eq!(options.source_content_length_hint, Some(0));
    assert_eq!(options.chunk, Some(0));
}

#[test]
fn test_copy_options_keep_absent_values_absent() {
    // C++ sends a value behind `has_value == false`; it must not reach core.
    assert_eq!(
        CopyOptions::from(absent_copy_options()),
        CopyOptions::default()
    );
}

#[test]
fn test_rename_options_carry_every_field() {
    for if_not_exists in [false, true] {
        let opts = ffi::FfiRenameOptions { if_not_exists };

        assert_eq!(
            RenameOptions::from(opts),
            {
                let mut options = RenameOptions::default();
                options.if_not_exists = if_not_exists;
                options
            },
            "if_not_exists={if_not_exists}"
        );
    }
}

#[test]
fn test_deleter_options_carry_every_field() {
    for concurrent in [0, 4] {
        let opts = ffi::FfiDeleterOptions { concurrent };

        assert_eq!(
            DeleterOptions::from(opts),
            {
                let mut options = DeleterOptions::default();
                options.concurrent = concurrent;
                options
            },
            "concurrent={concurrent}"
        );
    }
}

#[test]
fn test_restore_options_carry_every_field() {
    let opts = ffi::FfiRestoreOptions {
        version: bridge_string(Some("version")),
        if_not_exists: true,
    };

    let mut expected = RestoreOptions::default();
    expected.version = Some("version".to_string());
    expected.if_not_exists = true;
    assert_eq!(RestoreOptions::from(opts), expected);
}

#[test]
fn test_restore_options_keep_absent_values_absent() {
    // C++ sends a value behind `has_value == false`; it must not reach core.
    let opts = ffi::FfiRestoreOptions {
        version: bridge_string(None),
        if_not_exists: false,
    };

    assert_eq!(RestoreOptions::from(opts), RestoreOptions::default());
}

fn bridge_metadata_condition(
    present: bool,
    version: Option<&str>,
    etag: Option<&str>,
) -> ffi::OptionalMetadataCondition {
    ffi::OptionalMetadataCondition {
        has_value: present,
        version: bridge_string(version),
        etag: bridge_string(etag),
    }
}

fn absent_compose_options() -> ffi::FfiComposeOptions {
    ffi::FfiComposeOptions {
        cache_control: bridge_string(None),
        content_type: bridge_string(None),
        content_disposition: bridge_string(None),
        content_encoding: bridge_string(None),
        user_metadata: bridge_string_map(None),
        if_match: bridge_string(None),
        if_none_match: bridge_string(None),
        if_version_match: bridge_string(None),
        if_version_not_match: bridge_string(None),
        if_not_exists: false,
        if_not_changed: bridge_metadata_condition(false, Some("ignored-ver"), Some("\"ignored\"")),
        concurrent: 0,
    }
}

#[test]
fn test_compose_source_options_carry_every_field() {
    let opts = ffi::FfiComposeSourceOptions {
        version: bridge_string(Some("src-v1")),
        if_match: bridge_string(Some("\"src-etag\"")),
        if_not_changed: bridge_metadata_condition(true, Some("snap-v1"), Some("\"snap-etag\"")),
    };

    let mut expected_meta = MetadataBuilder::unknown();
    expected_meta.version("snap-v1").etag("\"snap-etag\"");
    let mut expected = ComposeSourceOptions::default();
    expected.version = Some("src-v1".to_string());
    expected.if_match = Some("\"src-etag\"".to_string());
    expected.if_not_changed = Some(expected_meta.build());
    assert_eq!(ComposeSourceOptions::from(opts), expected);
}

#[test]
fn test_compose_source_options_preserve_weak_and_empty_if_not_changed() {
    let weak_opts = ffi::FfiComposeSourceOptions {
        version: bridge_string(None),
        if_match: bridge_string(None),
        if_not_changed: bridge_metadata_condition(true, None, Some("W/\"weak-etag\"")),
    };
    let weak = ComposeSourceOptions::from(weak_opts);
    let weak_meta = weak.if_not_changed.expect("present metadata condition");
    assert_eq!(weak_meta.version(), None);
    assert_eq!(weak_meta.etag(), Some("W/\"weak-etag\""));

    let empty_opts = ffi::FfiComposeSourceOptions {
        version: bridge_string(None),
        if_match: bridge_string(None),
        if_not_changed: bridge_metadata_condition(true, None, None),
    };
    let empty = ComposeSourceOptions::from(empty_opts);
    let empty_meta = empty
        .if_not_changed
        .expect("empty metadata condition stays Some so core rejects ConfigInvalid");
    assert_eq!(empty_meta.version(), None);
    assert_eq!(empty_meta.etag(), None);
}

#[test]
fn test_compose_source_options_keep_absent_values_absent() {
    // C++ sends payloads behind `has_value == false`; they must not reach core.
    let opts = ffi::FfiComposeSourceOptions {
        version: bridge_string(None),
        if_match: bridge_string(None),
        if_not_changed: bridge_metadata_condition(false, Some("ignored-ver"), Some("\"ignored\"")),
    };

    assert_eq!(
        ComposeSourceOptions::from(opts),
        ComposeSourceOptions::default()
    );
}

#[test]
fn test_compose_options_carry_every_field() {
    let opts = ffi::FfiComposeOptions {
        cache_control: bridge_string(Some("no-cache")),
        content_type: bridge_string(Some("text/plain")),
        content_disposition: bridge_string(Some("attachment")),
        content_encoding: bridge_string(Some("gzip")),
        user_metadata: bridge_string_map(Some(&[("owner", "cpp"), ("Key", "Value")])),
        if_match: bridge_string(Some("\"etag-match\"")),
        if_none_match: bridge_string(Some("\"etag-none\"")),
        if_version_match: bridge_string(Some("v-match")),
        if_version_not_match: bridge_string(Some("v-none")),
        if_not_exists: true,
        if_not_changed: bridge_metadata_condition(true, Some("snap-v2"), Some("W/\"weak-etag\"")),
        concurrent: 4,
    };

    let mut expected_meta = MetadataBuilder::unknown();
    expected_meta.version("snap-v2").etag("W/\"weak-etag\"");
    let mut expected = ComposeOptions::default();
    expected.cache_control = Some("no-cache".to_string());
    expected.content_type = Some("text/plain".to_string());
    expected.content_disposition = Some("attachment".to_string());
    expected.content_encoding = Some("gzip".to_string());
    expected.user_metadata = Some(HashMap::from([
        ("owner".to_string(), "cpp".to_string()),
        ("Key".to_string(), "Value".to_string()),
    ]));
    expected.if_match = Some("\"etag-match\"".to_string());
    expected.if_none_match = Some("\"etag-none\"".to_string());
    expected.if_version_match = Some("v-match".to_string());
    expected.if_version_not_match = Some("v-none".to_string());
    expected.if_not_exists = true;
    expected.if_not_changed = Some(expected_meta.build());
    expected.concurrent = 4;
    assert_eq!(ComposeOptions::from(opts), expected);
}

#[test]
fn test_compose_options_keep_explicit_empty_user_metadata() {
    let opts = ffi::FfiComposeOptions {
        user_metadata: bridge_string_map(Some(&[])),
        ..absent_compose_options()
    };

    let options = ComposeOptions::from(opts);
    assert_eq!(options.user_metadata, Some(HashMap::new()));
}

#[test]
fn test_compose_options_keep_absent_values_absent() {
    // C++ sends payloads behind `has_value == false`; they must not reach core.
    assert_eq!(
        ComposeOptions::from(absent_compose_options()),
        ComposeOptions::default()
    );
}
