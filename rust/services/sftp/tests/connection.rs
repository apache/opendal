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

use std::error::Error as _;

use opendal_core::{ErrorKind, Operator};
use opendal_service_sftp::Sftp;

// Use the key-auth fixture in fixtures/sftp/docker-compose-sftp.yml.
fn fixture_builder(endpoint: &str) -> Sftp {
    Sftp::default()
        .endpoint(endpoint)
        .user("foo")
        .key(&std::env::var("OPENDAL_SFTP_KEY").unwrap())
        .known_hosts_strategy("accept")
}

#[tokio::test]
#[ignore = "requires the real OpenSSH SFTP fixture"]
async fn sshd_authentication_and_permission_failures_are_permanent() {
    let endpoint = std::env::var("OPENDAL_SFTP_ENDPOINT").unwrap();
    let op = Operator::new(fixture_builder(&endpoint)).unwrap();
    assert!(op.stat("upload/").await.unwrap().is_dir());

    let op = Operator::new(fixture_builder(&endpoint).user("invalid-opendal-user")).unwrap();
    let error = op.stat("upload/").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert!(!error.is_temporary(), "{error:?}");
    assert!(error.to_string().contains("authentication failed"));
    assert!(
        error
            .to_string()
            .contains("SSH connection and authentication")
    );

    let op = Operator::new(fixture_builder(&endpoint).root("/forbidden")).unwrap();
    let error = op.stat("file").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert!(!error.is_temporary(), "{error:?}");
    assert!(error.to_string().contains("SFTP root initialization"));
    assert!(
        error
            .source()
            .unwrap()
            .is::<russh_sftp::client::error::Error>()
    );
}

#[tokio::test]
#[ignore = "requires the real OpenSSH SFTP fixture"]
async fn sshd_connection_error_omits_endpoint_userinfo() {
    let endpoint = std::env::var("OPENDAL_SFTP_ENDPOINT").unwrap();
    let authority = endpoint.strip_prefix("ssh://").unwrap_or(&endpoint);
    let marker = "endpoint-test-marker";
    // A password in the endpoint fails the build, so the marker is the user.
    let endpoint = format!("ssh://invalid-opendal-user-{marker}@{authority}");

    let op = Operator::new(fixture_builder(&endpoint)).unwrap();
    let error = op.stat("upload/").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{error:?}");
    assert!(!error.is_temporary(), "{error:?}");
    assert!(
        error
            .to_string()
            .contains("SSH connection and authentication")
    );
    assert!(!format!("{error:?}").contains(marker), "{error:?}");
}
