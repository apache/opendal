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

use bytes::Buf;
use opendal_core::raw::*;
use opendal_core::*;

use super::core::LakefsListResponse;
use super::core::parse_error;
use super::core::{ErrorContext, LakefsCore};

pub struct LakefsLister {
    core: Arc<LakefsCore>,
    ctx: OperationContext,
    path: String,
    delimiter: &'static str,
    amount: Option<usize>,
    after: Option<String>,
}

impl LakefsLister {
    pub fn new(
        core: Arc<LakefsCore>,
        ctx: OperationContext,
        path: String,
        amount: Option<usize>,
        after: Option<&str>,
        recursive: bool,
    ) -> Self {
        let delimiter = if recursive { "" } else { "/" };
        Self {
            core,
            ctx,
            path,
            delimiter,
            amount,
            after: after.map(String::from),
        }
    }
}

impl oio::PageList for LakefsLister {
    async fn next_page(&self, ctx: &mut oio::PageContext) -> Result<()> {
        let response = self
            .core
            .list_objects(
                &self.ctx,
                &self.path,
                self.delimiter,
                &self.amount,
                // start_after applies to the first page; later pages resume from the
                // cursor the previous response returned.
                if ctx.token.is_empty() {
                    self.after.clone()
                } else {
                    Some(ctx.token.clone())
                },
            )
            .await?;

        let status_code = response.status();
        if !status_code.is_success() {
            let error = parse_error(ErrorContext::new(ServiceOperation("ListObjects")), response);
            return Err(error);
        }

        let bytes = response.into_body();

        let decoded_response: LakefsListResponse =
            serde_json::from_reader(bytes.reader()).map_err(new_json_deserialize_error)?;

        decoded_response.fill_page(&self.core.root, ctx)
    }
}

impl LakefsListResponse {
    fn fill_page(self, root: &str, ctx: &mut oio::PageContext) -> Result<()> {
        let pagination = self.pagination;
        ctx.done = !pagination.has_more;
        ctx.token = pagination.next_offset;

        for status in self.results {
            let entry_type = match status.path_type.as_str() {
                "common_prefix" => EntryMode::DIR,
                "object" if status.path.ends_with('/') => EntryMode::DIR,
                "object" => EntryMode::FILE,
                _ => EntryMode::Unknown,
            };

            let mut meta = match entry_type {
                EntryMode::FILE => status
                    .size_bytes
                    .map_or_else(MetadataBuilder::unknown, MetadataBuilder::file),
                EntryMode::DIR => MetadataBuilder::dir(),
                EntryMode::Unknown => MetadataBuilder::unknown(),
            };

            let mtime = status.mtime;
            if mtime != 0 {
                meta.last_modified(Timestamp::from_second(mtime).map_err(|err| {
                    Error::new(
                        ErrorKind::Unexpected,
                        format!("convert '{mtime}' seconds into timestamp failed"),
                    )
                    .set_source(err)
                })?);
            }

            ctx.entries.push_back(oio::Entry::new(
                &build_relative_path(root, &status.path),
                meta.build(),
            ));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_rejects_unrepresentable_mtime() {
        // lakeFS 1.89.1 preserves 9999-12-31T23:59:59Z through linkPhysicalAddress.
        // ListObjects response with the random prefix and storage address abbreviated.
        let page: LakefsListResponse = serde_json::from_str(r#"{
            "pagination": {"has_more": false, "max_per_page": 1000, "next_offset": "", "results": 1},
            "results": [{
                "path": "sentinel/data", "path_type": "object", "mtime": 253402300799,
                "physical_address": "local:///.../data", "size_bytes": 6,
                "checksum": "866648163d1bdbd266d02d5888e3ffe4", "content_type": "application/octet-stream"
            }]
        }"#).unwrap();
        let mut ctx = oio::PageContext {
            done: false,
            token: String::new(),
            entries: Default::default(),
        };
        let err = page.fill_page("/", &mut ctx).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert!(!err.is_temporary());
        assert!(err.message().contains("253402300799"));
    }
}
