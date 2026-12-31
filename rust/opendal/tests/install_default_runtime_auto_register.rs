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

#![cfg(all(feature = "auto-register-services", not(target_arch = "wasm32")))]

use opendal::{ErrorKind, Operator, OperatorRegistry};

#[test]
fn install_default_runtime_after_auto_register_keeps_defaults() {
    // Under auto-register-services, the startup constructor has already called
    // install_default(); calling install_default_runtime() afterwards must be
    // a harmless no-op that leaves registry and defaults intact.
    opendal::install_default_runtime();
    opendal::install_default();

    assert!(OperatorRegistry::get().schemes().contains("memory"));
    let err = Operator::from_uri("memory:///?layers=capability_override").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(
        err.to_string()
            .contains("at least one assignment is required"),
        "{err}"
    );
}
