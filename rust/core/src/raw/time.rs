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

//! Time related utils.

use crate::*;

pub use jiff::SignedDuration;
pub use std::time::{Duration, UNIX_EPOCH};
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub use std::time::{Instant, SystemTime};
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use web_time::{Instant, SystemTime};

/// Parse an ISO 8601 timestamp from a service response.
pub fn parse_timestamp(s: &str) -> Result<Timestamp> {
    s.parse().map_err(|err: jiff::Error| {
        Error::new(
            ErrorKind::Unexpected,
            format!("parse '{s}' into timestamp failed"),
        )
        .set_source(err)
    })
}

/// Report a service timestamp outside the supported range.
pub fn new_timestamp_error(err: jiff::Error) -> Error {
    Error::new(ErrorKind::Unexpected, "input timestamp overflow").set_source(err)
}

/// Format a timestamp as an HTTP date with a two-digit day and GMT zone.
/// HTTP dates omit fractional seconds.
pub fn format_http_date(timestamp: Timestamp) -> String {
    timestamp.strftime("%a, %d %b %Y %T GMT").to_string()
}

/// Parse an RFC 2822 date, including the GMT form used in HTTP headers.
pub fn parse_rfc2822(s: &str) -> Result<Timestamp> {
    jiff::fmt::rfc2822::parse(s)
        .map(|zoned| zoned.timestamp())
        .map_err(|err| {
            Error::new(
                ErrorKind::Unexpected,
                format!("parse '{s}' into rfc2822 failed"),
            )
            .set_source(err)
        })
}

/// Parse a duration encoded either as ISO-8601 (e.g. `PT5M`) or friendly (e.g. `5m`).
#[inline]
pub fn signed_to_duration(value: &str) -> Result<Duration> {
    let signed = value.parse::<SignedDuration>().map_err(|err| {
        Error::new(ErrorKind::ConfigInvalid, "failed to parse duration").set_source(err)
    })?;

    signed_duration_to_duration(signed)
}

/// Convert a jiff [`SignedDuration`] into an unsigned [`Duration`].
#[inline]
pub fn signed_duration_to_duration(value: SignedDuration) -> Result<Duration> {
    Duration::try_from(value).map_err(|err| {
        Error::new(
            ErrorKind::ConfigInvalid,
            "duration must not be negative or overflow",
        )
        .set_source(err)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_time() -> Timestamp {
        "2022-03-01T08:12:34Z".parse().unwrap()
    }

    #[test]
    fn test_format_http_date() {
        let t = test_time() + Duration::from_nanos(999_999_999);
        assert_eq!("Tue, 01 Mar 2022 08:12:34 GMT", format_http_date(t));
        assert_eq!(
            format_http_date(Timestamp::from_millisecond(-1).unwrap()),
            "Wed, 31 Dec 1969 23:59:59 GMT"
        );
    }

    #[test]
    fn test_parse_rfc3339() {
        let t = test_time();

        for v in [
            "2022-03-01T08:12:34Z",
            "2022-03-01T08:12:34+00:00",
            "2022-03-01T08:12:34.00+00:00",
        ] {
            assert_eq!(t, parse_timestamp(v).expect("must be valid time"));
        }
    }

    #[test]
    fn test_parse_rfc2822() {
        let s = "Sat, 29 Oct 1994 15:43:31 -0400";
        let v = parse_rfc2822(s).unwrap();
        assert_eq!("Sat, 29 Oct 1994 19:43:31 GMT", format_http_date(v));
        assert_eq!(
            parse_rfc2822("invalid").unwrap_err().kind(),
            ErrorKind::Unexpected
        );
    }

    #[test]
    fn test_timestamp_to_system_time() {
        let ts = test_time();
        let system_time = std::time::SystemTime::try_from(ts).unwrap();

        assert_eq!(Timestamp::try_from(system_time).unwrap(), ts);
    }

    #[cfg(all(unix, target_pointer_width = "64"))]
    #[test]
    fn test_min_and_max_timestamps_convert_to_system_time() {
        std::time::SystemTime::try_from(Timestamp::MIN).unwrap();
        std::time::SystemTime::try_from(Timestamp::MAX).unwrap();
    }

    #[test]
    fn timestamp_errors_retain_the_jiff_source() {
        use std::error::Error as _;

        for error in [
            parse_timestamp("invalid").unwrap_err(),
            new_timestamp_error(Timestamp::from_second(i64::MAX).unwrap_err()),
        ] {
            assert_eq!(error.kind(), ErrorKind::Unexpected);
            assert!(error.source().unwrap().is::<jiff::Error>());
        }
    }

    #[test]
    fn test_signed_duration_to_duration_rejects_negative_values() {
        assert!(signed_duration_to_duration(SignedDuration::from_secs(-1)).is_err());
    }
}
