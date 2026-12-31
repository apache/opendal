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

use std::env;

use libtest_mimic::{Arguments, Completion, Trial};
use opendal_core::BytesRange;
use opendal_core::ErrorKind;
use opendal_core::OperatorRegistry;
use opendal_service_remotestorage::{REMOTESTORAGE_SCHEME, register_remotestorage_service};

fn main() {
    let selected = env::var("OPENDAL_TEST").as_deref() == Ok(REMOTESTORAGE_SCHEME)
        && env::var("OPENDAL_TEST_SETUP").as_deref() == Ok("armadietto");
    let test = Trial::ignorable_test("ignored_ranges_fail_on_armadietto", move || {
        if !selected {
            return Ok(Completion::ignored_with(
                "requires OPENDAL_TEST=remotestorage and OPENDAL_TEST_SETUP=armadietto",
            ));
        }
        ignored_ranges_fail_on_armadietto()?;
        Ok(Completion::Completed)
    })
    .with_ignored_flag(!selected);
    libtest_mimic::run(&Arguments::from_args(), vec![test]).exit();
}

#[tokio::main(flavor = "current_thread")]
async fn ignored_ranges_fail_on_armadietto() -> opendal_core::Result<()> {
    opendal_executor_tokio::install_default();
    opendal_http_transport_reqwest::install_default();
    register_remotestorage_service(OperatorRegistry::get());
    let op = opendal_testkit::init_test_service()?.expect("Armadietto requires OPENDAL_TEST");

    let offset = op.read_with("normal_file.txt").range(1024..2048).await;
    let suffix = op
        .read_with("normal_file.txt")
        .range(BytesRange::suffix(1024))
        .await;

    for (name, result) in [("offset", offset), ("suffix", suffix)] {
        let err = result.expect_err("ranged read must fail when the server ignores Range");
        assert_eq!(err.kind(), ErrorKind::Unexpected, "{name} range");
        assert!(err.is_permanent(), "{name} range error must be permanent");
        assert!(
            !err.is_temporary(),
            "{name} range error must not be retried"
        );
    }

    Ok(())
}
