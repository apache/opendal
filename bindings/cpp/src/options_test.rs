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

//! The generated `ListOptions`, `StatOptions`, and `DeleteOptions`
//! conversions in `options.rs` carry every bridge field to the core field of
//! the same name, and absent values stay absent.

use opendal::options::DeleteOptions;
use opendal::options::ListOptions;
use opendal::options::StatOptions;
use opendal::raw::Timestamp;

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

    let expected = ListOptions {
        limit: Some(16),
        start_after: Some("start_after".to_string()),
        recursive: true,
        versions: true,
        deleted: true,
        ..Default::default()
    };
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
    };

    let expected = StatOptions {
        version: Some("version".to_string()),
        if_match: Some("if_match".to_string()),
        if_none_match: Some("if_none_match".to_string()),
        if_modified_since: Some(Timestamp::new(1_700_000_000, 250_000).unwrap()),
        if_unmodified_since: Some(Timestamp::new(-1, 999_999_000).unwrap()),
        override_content_type: Some("override_content_type".to_string()),
        override_cache_control: Some("override_cache_control".to_string()),
        override_content_disposition: Some("override_content_disposition".to_string()),
        ..Default::default()
    };
    assert_eq!(StatOptions::try_from(opts).unwrap(), expected);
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
    let expected = DeleteOptions {
        version: Some("version".to_string()),
        recursive: true,
        ..Default::default()
    };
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
