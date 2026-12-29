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

use opendal_core::MetadataBuilder;
use opendal_core::Result;
use opendal_core::Timestamp;
use opendal_core::raw::*;

pub struct HdfsLister {
    root: String,

    rd: hdrs::Readdir,

    current_path: Option<String>,
}

fn normalize_dir_entry_path(path: &str) -> String {
    if path.is_empty() || path == "/" {
        "/".to_string()
    } else if path.ends_with('/') {
        path.to_string()
    } else {
        format!("{path}/")
    }
}

impl HdfsLister {
    pub fn new(root: &str, rd: hdrs::Readdir, path: &str) -> Self {
        Self {
            root: root.to_string(),

            rd,

            current_path: Some(normalize_dir_entry_path(path)),
        }
    }
}

impl oio::List for HdfsLister {
    async fn next(&mut self) -> Result<Option<oio::Entry>> {
        if let Some(path) = self.current_path.take() {
            return Ok(Some(oio::Entry::new(&path, MetadataBuilder::dir().build())));
        }

        let de = match self.rd.next() {
            Some(de) => de,
            None => return Ok(None),
        };

        let path = build_relative_path(&self.root, de.path());

        let entry = if de.is_file() {
            let mut meta = MetadataBuilder::file(de.len());
            meta.last_modified(Timestamp::try_from(de.modified()).map_err(new_timestamp_error)?);
            oio::Entry::new(&path, meta.build())
        } else if de.is_dir() {
            // Make sure we are returning the correct path.
            oio::Entry::new(&format!("{path}/"), MetadataBuilder::dir().build())
        } else {
            oio::Entry::new(&path, MetadataBuilder::unknown().build())
        };

        Ok(Some(entry))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_dir_entry_path_ensures_trailing_slash() {
        assert_eq!(normalize_dir_entry_path(""), "/");
        assert_eq!(normalize_dir_entry_path("/"), "/");
        assert_eq!(normalize_dir_entry_path("sub/"), "sub/");
        assert_eq!(normalize_dir_entry_path("sub"), "sub/");
        assert_eq!(normalize_dir_entry_path("a/b"), "a/b/");

        let entry = oio::Entry::new(
            &normalize_dir_entry_path("sub"),
            MetadataBuilder::dir().build(),
        );
        assert_eq!(entry.path(), "sub/");
    }
}
