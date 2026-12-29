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

use dav_server::fs::FsError;
use dav_server::fs::{DavMetaData, FsResult};
use opendal_core::Metadata;
use std::time::SystemTime;

/// OpendalMetaData is a `DavMetaData` implementation for opendal.
#[derive(Debug, Clone)]
pub struct OpendalMetaData {
    metadata: Metadata,
}

impl OpendalMetaData {
    /// Create a new opendal metadata.
    pub fn new(metadata: Metadata) -> Self {
        OpendalMetaData { metadata }
    }

    pub(super) fn can_use_listing(metadata: &Metadata) -> bool {
        // File metadata always carries its full length, including for empty files.
        metadata.is_file()
            && !metadata.is_deleted()
            && metadata.is_current() != Some(false)
            && metadata.last_modified().is_some()
            && metadata
                .etag()
                .is_some_and(|etag| !etag.is_empty() && Self::strong_etag(etag).is_some())
    }

    fn strong_etag(etag: &str) -> Option<&str> {
        let tag = match etag.strip_prefix('"') {
            Some(quoted) => quoted.strip_suffix('"')?,
            None => etag,
        };

        // dav-server quotes the ETag header, so return only opaque tag bytes allowed by RFC 9110.
        //   entity-tag = [ weak ] opaque-tag
        //   weak       = %s"W/"
        //   opaque-tag = DQUOTE *etagc DQUOTE
        //   etagc      = %x21 / %x23-7E / obs-text
        //   obs-text   = %x80-FF
        tag.bytes()
            .all(|b| matches!(b, 0x21 | 0x23..=0x7e | 0x80..=0xff))
            .then_some(tag)
    }
}

impl DavMetaData for OpendalMetaData {
    fn len(&self) -> u64 {
        self.metadata.content_length()
    }

    fn modified(&self) -> FsResult<SystemTime> {
        match self.metadata.last_modified() {
            Some(t) => SystemTime::try_from(t).map_err(|_| FsError::GeneralFailure),
            None => Err(FsError::GeneralFailure),
        }
    }

    fn is_dir(&self) -> bool {
        self.metadata.is_dir()
    }

    fn etag(&self) -> Option<String> {
        Self::strong_etag(self.metadata.etag()?).map(str::to_owned)
    }

    fn is_file(&self) -> bool {
        self.metadata.is_file()
    }

    fn is_symlink(&self) -> bool {
        false
    }

    fn status_changed(&self) -> FsResult<SystemTime> {
        match self.metadata.last_modified() {
            Some(t) => SystemTime::try_from(t).map_err(|_| FsError::GeneralFailure),
            None => Err(FsError::GeneralFailure),
        }
    }
}
