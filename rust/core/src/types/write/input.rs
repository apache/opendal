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

use std::ops::Range;

use crate::{Buffer, Reader};

/// A complete buffered payload or a replayable range for [`Operator::write`](crate::Operator::write).
///
/// Keep the source stable until the write returns. Parts, retries and redirects
/// may read the same range independently. Pin a version or strong ETag where possible.
/// Use independent concurrency limits for source and destination to avoid deadlock.
/// Dropping the write future can leave a multipart upload pending. It does not
/// guarantee an abort or roll back data already committed by the destination.
pub struct WriteInput(pub(crate) WriteInputInner);

#[derive(Clone)]
pub(crate) enum WriteInputInner {
    Buffer(Buffer),
    Source(Reader, Range<u64>),
}

impl WriteInput {
    /// Write an in-memory payload using the normal buffered writer.
    pub fn from_buffer(bs: impl Into<Buffer>) -> Self {
        Self(WriteInputInner::Buffer(bs.into()))
    }

    /// Stream an exact, absolute byte range. Empty ranges write zero bytes.
    /// Inverted ranges fail with [`ConfigInvalid`](crate::ErrorKind::ConfigInvalid) at write time.
    pub fn from_reader(reader: Reader, range: Range<u64>) -> Self {
        Self(WriteInputInner::Source(reader, range))
    }
}

impl<T: Into<Buffer>> From<T> for WriteInput {
    fn from(bs: T) -> Self {
        Self::from_buffer(bs)
    }
}

impl<R: Into<Reader>> From<(R, Range<u64>)> for WriteInput {
    fn from((reader, range): (R, Range<u64>)) -> Self {
        Self::from_reader(reader.into(), range)
    }
}
