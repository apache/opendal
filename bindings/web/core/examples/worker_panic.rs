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
use wasm_bindgen_futures::JsFuture;

// Keep the fault in the same Wasm instance as the real Memory adapter, but
// never expose the panic entry point in a production package.
#[wasm_bindgen]
pub fn load(uri: &str, options: Vec<String>, transport: JsValue) -> Result<Adapter, JsValue> {
    Adapter::load(&["memory"], uri, options, transport)
}

#[wasm_bindgen]
pub async fn panic_after(operation: js_sys::Promise) -> Result<(), JsValue> {
    JsFuture::from(operation).await?;
    panic!("worker isolation test");
}
