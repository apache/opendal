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

#![allow(
    rustdoc::broken_intra_doc_links,
    reason = "YARD's syntax for documentation"
)]
#![allow(rustdoc::invalid_html_tags, reason = "YARD's syntax for documentation")]
#![allow(rustdoc::bare_urls, reason = "YARD's syntax for documentation")]

use std::collections::HashMap;

use magnus::Error;
use magnus::RHash;
use magnus::RModule;
use magnus::Ruby;
use magnus::class::Class;
use magnus::method;

use crate::*;

/// @yard
/// Represents a presigned HTTP request returned by presign operations.
///
/// Send the returned {#http_method}, {#uri}, and {#headers} with an HTTP
/// client to perform the signed operation. Treat the URI and headers as
/// credentials and keep them out of logs. When a service is configured with a
/// pre-generated token (such as Azure Blob `sas_token`), OpenDAL appends that
/// token unchanged without narrowing its scope or expiry.
#[magnus::wrap(class = "OpenDal::PresignedRequest", free_immediately, size)]
pub struct PresignedRequest {
    http_method: String,
    uri: String,
    headers: HashMap<String, String>,
}

impl PresignedRequest {
    // Validate and copy headers eagerly so presigning fails before returning a
    // request whose `#headers` hash could not represent all signed fields
    // faithfully (e.g. duplicate header names or non-ASCII values).
    pub fn try_new(ruby: &Ruby, req: ocore::raw::PresignedRequest) -> Result<Self, Error> {
        let mut headers = HashMap::with_capacity(req.header().len());
        for (key, value) in req.header().iter() {
            let value = value.to_str().map_err(|err| {
                format_magnus_error(
                    ruby,
                    ocore::Error::new(ocore::ErrorKind::Unexpected, err.to_string()),
                )
            })?;
            if headers
                .insert(key.as_str().to_string(), value.to_string())
                .is_some()
            {
                return Err(format_magnus_error(
                    ruby,
                    ocore::Error::new(
                        ocore::ErrorKind::Unexpected,
                        format!("duplicate header in presigned request: {}", key.as_str()),
                    ),
                ));
            }
        }

        Ok(Self {
            http_method: req.method().as_str().to_string(),
            uri: req.uri().to_string(),
            headers,
        })
    }

    /// @yard
    /// @def http_method
    /// Returns the HTTP method of this presigned request.
    /// @return [String]
    fn http_method(&self) -> &str {
        &self.http_method
    }

    /// @yard
    /// @def uri
    /// Returns the signed URI of this presigned request.
    /// @return [String]
    fn uri(&self) -> &str {
        &self.uri
    }

    /// @yard
    /// @def headers
    /// Returns the HTTP headers that must be sent with this presigned request.
    /// @return [Hash{String => String}]
    fn headers(ruby: &Ruby, rb_self: &Self) -> RHash {
        ruby.hash_from_iter(
            rb_self
                .headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        )
    }
}

pub fn include(ruby: &Ruby, gem_module: &RModule) -> Result<(), Error> {
    let class = gem_module.define_class("PresignedRequest", ruby.class_object())?;
    // Instances are only produced from validated core presigned requests.
    class.undef_default_alloc_func();
    // Named `http_method` rather than `method` to avoid shadowing Ruby's `Object#method`.
    class.define_method("http_method", method!(PresignedRequest::http_method, 0))?;
    class.define_method("uri", method!(PresignedRequest::uri, 0))?;
    class.define_method("headers", method!(PresignedRequest::headers, 0))?;

    Ok(())
}
