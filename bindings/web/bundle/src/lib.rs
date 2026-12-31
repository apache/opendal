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

#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use opendal_wasm_service::Adapter;
use wasm_bindgen::prelude::*;

#[cfg(any(
    feature = "services-opfs",
    feature = "services-s3",
    feature = "layers-retry",
    feature = "layers-timeout"
))]
#[wasm_bindgen(start)]
pub fn register() {
    let registry = opendal_core::OperatorRegistry::get();
    #[cfg(feature = "services-opfs")]
    opendal_service_opfs::register_opfs_service(registry);
    #[cfg(feature = "services-s3")]
    opendal_service_s3::register_s3_service(registry);
    #[cfg(feature = "layers-retry")]
    opendal_layer_retry::register_retry_layer(registry);
    #[cfg(feature = "layers-timeout")]
    opendal_layer_timeout::register_timeout_layer(registry);
}

#[wasm_bindgen]
pub fn load(uri: &str, options: Vec<String>, transport: JsValue) -> Result<Adapter, JsValue> {
    let schemes = &[
        #[cfg(feature = "services-memory")]
        "memory",
        #[cfg(feature = "services-opfs")]
        "opfs",
        #[cfg(feature = "services-s3")]
        "s3",
    ];
    Adapter::load(schemes, uri, options, transport)
}
