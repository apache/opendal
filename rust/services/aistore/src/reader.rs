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

use http::Response;
use http::StatusCode;

use super::core::AistoreCore;
use super::core::parse_error;
use super::core::parse_object_metadata;
use opendal_core::raw::*;
use opendal_core::*;

pub struct AistoreReader {
    core: Arc<AistoreCore>,
    ctx: OperationContext,
    path: String,
}

impl AistoreReader {
    pub(super) fn new(core: Arc<AistoreCore>, ctx: OperationContext, path: &str) -> Self {
        Self {
            core,
            ctx,
            path: path.to_string(),
        }
    }
}

impl oio::StreamRead for AistoreReader {
    async fn open(&self, range: BytesRange) -> Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let resp = self.core.get(&self.ctx, &self.path, range).await?;

        match resp.status() {
            StatusCode::OK if range.is_full() => {
                let rp = match parse_content_length(resp.headers())? {
                    Some(len) => RpRead::new(parse_object_metadata(resp.headers(), Some(len))?),
                    None => RpRead::default(),
                };
                Ok((rp, Box::new(resp.into_body())))
            }
            StatusCode::OK => {
                let (parts, _body) = resp.into_parts();
                let err = Error::new(
                    ErrorKind::Unexpected,
                    "AIStore server returned 200 OK for ranged read instead of 206 Partial Content",
                )
                .with_context("service_operation", "GetObject")
                .with_context("range", range.to_header());
                Err(with_error_response_context(err, parts))
            }
            StatusCode::PARTIAL_CONTENT => {
                let rp = match parse_content_range(resp.headers())?.and_then(|v| v.size()) {
                    Some(total_size) => {
                        RpRead::new(parse_object_metadata(resp.headers(), Some(total_size))?)
                    }
                    None => RpRead::default(),
                };
                Ok((rp, Box::new(resp.into_body())))
            }
            _ => {
                let (parts, mut body) = resp.into_parts();
                let buf = body.to_buffer().await?;
                Err(parse_error(
                    ServiceOperation("GetObject"),
                    Response::from_parts(parts, buf),
                ))
            }
        }
    }
}
