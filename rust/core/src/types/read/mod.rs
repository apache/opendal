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

#[allow(clippy::module_inception)]
mod reader;
pub use reader::FutureFetch;
pub use reader::Reader;

mod buffer_stream;
pub use buffer_stream::BufferStream;

#[cfg(test)]
pub(crate) mod test_utils;

#[cfg(any(feature = "blocking", feature = "futures"))]
mod futures_async_reader;
#[cfg(all(feature = "blocking", not(feature = "futures")))]
pub(crate) use futures_async_reader::FuturesAsyncReader;
#[cfg(feature = "futures")]
pub use futures_async_reader::FuturesAsyncReader;

#[cfg(feature = "futures")]
mod futures_bytes_stream;
#[cfg(feature = "futures")]
pub use futures_bytes_stream::FuturesBytesStream;
