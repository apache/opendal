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

use opendal::HttpTransporter;
use opendal::Operator;
use opendal::services::S3;
use opendal_http_transport_reqwest::ReqwestTransport;
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub async fn hello_world() -> String {
    HttpTransporter::install_default(ReqwestTransport::default());

    let cfg = S3::default()
        .endpoint("http://127.0.0.1:9000")
        .access_key_id("minioadmin")
        .secret_access_key("minioadmin")
        .bucket("test")
        .region("us-east-1");

    let op = Operator::new(cfg).unwrap();
    op.write(
        "test",
        "Hello, WASM! We are from OpenDAL at rust side!"
            .as_bytes()
            .to_vec(),
    )
    .await
    .unwrap();
    let bs = op.read("test").await.unwrap().to_bytes();
    String::from_utf8_lossy(&bs).to_string()
}
