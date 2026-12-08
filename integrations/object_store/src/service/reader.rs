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

use std::sync::Arc;

use bytes::Bytes;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;

use opendal::raw::*;
use opendal::*;

use super::core::{format_get_metadata, format_get_range, parse_op_read};
use super::error::{parse_error, parse_get_error};

/// ObjectStore reader
pub struct ObjectStoreReader {
    store: Arc<dyn ObjectStore + 'static>,
    path: ObjectStorePath,
    options: GetOptions,
    conditional: bool,
}

impl ObjectStoreReader {
    pub(crate) fn new(
        store: Arc<dyn ObjectStore + 'static>,
        path: &str,
        args: OpRead,
    ) -> Result<Self> {
        Ok(Self {
            store,
            path: ObjectStorePath::from(path),
            options: parse_op_read(&args)?,
            conditional: args.is_conditional(),
        })
    }

    async fn parse_open_error(&self, range: Option<&GetRange>, err: object_store::Error) -> Error {
        // `object_store::Error` has no dedicated range variant and wraps
        // unsatisfiable range failures in `Error::Generic`.
        if let Some(range) = range
            && matches!(err, object_store::Error::Generic { .. })
            && !matches!(range, GetRange::Suffix(_))
        {
            if range.is_valid().is_err() {
                return Error::new(ErrorKind::RangeNotSatisfied, "range is not satisfiable")
                    .set_source(err);
            }

            let head_opts = GetOptions {
                head: true,
                version: self.options.version.clone(),
                ..Default::default()
            };
            if let Ok(head) = self.store.get_opts(&self.path, head_opts).await
                && range.as_range(head.meta.size).is_err()
            {
                return Error::new(ErrorKind::RangeNotSatisfied, "range is not satisfiable")
                    .set_source(err);
            }
        }

        parse_get_error(err, self.conditional)
    }
}

impl oio::StreamRead for ObjectStoreReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let range = format_get_range(range)?;
        let opts = GetOptions {
            range: range.clone(),
            ..self.options.clone()
        };
        let result = match self.store.get_opts(&self.path, opts).await {
            Ok(result) => result,
            Err(err) => return Err(self.parse_open_error(range.as_ref(), err).await),
        };
        let rp = RpRead::new(format_get_metadata(&result));
        let stream = ObjectStoreReadStream::new(result.into_stream());

        Ok((rp, Box::new(stream) as Box<dyn oio::ReadStreamDyn>))
    }
}

/// ObjectStore read stream
pub struct ObjectStoreReadStream {
    bytes_stream: BoxStream<'static, object_store::Result<Bytes>>,
}

impl ObjectStoreReadStream {
    fn new(bytes_stream: BoxStream<'static, object_store::Result<Bytes>>) -> Self {
        Self { bytes_stream }
    }
}

// ObjectStoreReadStream is safe to share between threads, because the `read()` method requires
// `&mut self`.
unsafe impl Sync for ObjectStoreReadStream {}

impl oio::ReadStream for ObjectStoreReadStream {
    async fn read(&mut self) -> Result<Buffer> {
        let bs = self.bytes_stream.try_next().await.map_err(parse_error)?;
        Ok(bs.map(Buffer::from).unwrap_or_default())
    }
}
