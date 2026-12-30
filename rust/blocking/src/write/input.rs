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

use opendal_core::Buffer;

/// A buffered payload or a replayable reader range for [`Operator::write`](crate::Operator::write).
///
/// Keep the source stable until the write returns. The destination may read
/// the same range more than once. See [`opendal_core::WriteInput`] for details.
pub struct WriteInput(opendal_core::WriteInput);

impl WriteInput {
    /// Write an in-memory payload.
    pub fn from_buffer(bs: impl Into<Buffer>) -> Self {
        Self(opendal_core::WriteInput::from_buffer(bs))
    }

    /// Stream an exact, absolute range from a blocking or async reader.
    ///
    /// Empty ranges write zero bytes. Inverted ranges return
    /// [`ConfigInvalid`](opendal_core::ErrorKind::ConfigInvalid) at write time.
    pub fn from_reader(reader: impl Into<opendal_core::Reader>, range: Range<u64>) -> Self {
        Self(opendal_core::WriteInput::from_reader(reader.into(), range))
    }

    /// Return the input for the async operator.
    pub fn into_inner(self) -> opendal_core::WriteInput {
        self.0
    }
}

impl<T: Into<opendal_core::WriteInput>> From<T> for WriteInput {
    fn from(input: T) -> Self {
        Self(input.into())
    }
}
