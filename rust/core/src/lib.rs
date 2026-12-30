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

#![doc(html_logo_url = "https://opendal.apache.org/img/logo.svg")]
#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
// Make sure all our public APIs have docs.
#![deny(missing_docs)]

// Private module with public types, they will be accessed via `opendal::Xxxx`
mod types;
pub use types::*;

/// An instant with nanosecond precision, used for metadata and time-based conditions.
///
/// This is Jiff's timestamp type. Parsing and conversion to and from
/// [`std::time::SystemTime`] are fallible. The precision available in
/// [`Metadata::last_modified`] depends on the service. HTTP date headers
/// carry only whole seconds.
///
/// ```
/// use opendal_core::{MetadataBuilder, Timestamp};
///
/// let time: Timestamp = "1969-12-31T23:59:59.123456789Z".parse()?;
/// let mut builder = MetadataBuilder::file(0);
/// builder.last_modified(time);
/// assert_eq!(builder.build().last_modified(), Some(time));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub use jiff::Timestamp;

// Public modules, they will be accessed like `opendal::layers::Xxxx`
#[cfg(feature = "blocking")]
pub mod blocking;
pub mod docs;
pub mod layers;
pub mod raw;
pub mod services;

/// Re-export of the [`reqsign_core`] crate that services sign requests with.
///
/// Service builders that accept custom credentials use the `ProvideCredential`
/// trait in their `credential_provider` methods. Implement providers against
/// this re-export so their types match those used by the services.
#[cfg(feature = "reqsign")]
pub use reqsign_core;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_types_are_send_and_sync() {
        fn assert_send_sync<T: Send + Sync + 'static>() {}

        assert_send_sync::<Entry>();
        assert_send_sync::<Capability>();
        assert_send_sync::<Error>();
        assert_send_sync::<Reader>();
        assert_send_sync::<Writer>();
        assert_send_sync::<WriteResumeToken>();
        assert_send_sync::<Lister>();
        assert_send_sync::<Operator>();
    }

    #[test]
    fn io_adapters_implement_expected_traits() {
        fn assert_stream<T: Unpin + raw::MaybeSend + 'static>() {}
        fn assert_sync_adapter<T: Unpin + raw::MaybeSend + Sync + 'static>() {}

        assert_stream::<BufferStream>();
        assert_sync_adapter::<Reader>();
        #[cfg(feature = "blocking")]
        {
            assert_sync_adapter::<blocking::StdBytesIterator>();
            assert_sync_adapter::<blocking::StdReader>();
            assert_sync_adapter::<blocking::StdWriter>();
        }
        #[cfg(feature = "futures")]
        {
            assert_sync_adapter::<FuturesAsyncReader>();
            assert_sync_adapter::<FuturesBytesStream>();
            assert_sync_adapter::<BufferSink>();
            assert_sync_adapter::<FuturesAsyncWriter>();
            assert_sync_adapter::<FuturesBytesSink>();
        }
    }
}
