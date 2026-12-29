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

use opendal_core::Operator;
use opendal_core::raw::oio::List;
use opendal_service_sftp::Sftp;

#[tokio::test]
async fn cancelled_readdir_resumes_the_same_batch() {
    if std::env::var("OPENDAL_TEST").as_deref() != Ok("sftp") {
        eprintln!("requires the OpenSSH SFTP behavior fixture");
        return;
    }
    let options = std::env::vars().filter_map(|(key, value)| {
        let key = key.strip_prefix("OPENDAL_SFTP_")?;
        (value != "__OPENDAL_TEST_UNSET__").then(|| (key.to_ascii_lowercase(), value))
    });
    let op = Operator::from_iter::<Sftp>(options).unwrap();
    let dir = format!(
        "batch-{}-{}/",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    // OpenSSH returns at most 100 names per READDIR.
    let mut expected = vec![dir.clone()];
    for i in 0..150 {
        let path = format!("{dir}{i}");
        op.write(&path, "data").await.unwrap();
        expected.push(path);
    }
    let mut listing = op
        .base_service()
        .list_dyn(op.base_context(), &dir, Default::default())
        .unwrap();
    let mut actual = vec![listing.next().await.unwrap().unwrap().path().to_owned()];
    // On this single-thread runtime the SSH task cannot deliver the next
    // batch during one poll. Drop the raw next future at that boundary.
    while let std::task::Poll::Ready(entry) = futures::poll!(Box::pin(listing.next())) {
        actual.push(
            entry
                .unwrap()
                .expect("expected another batch")
                .path()
                .to_owned(),
        );
    }
    while let Some(entry) = listing.next().await.unwrap() {
        actual.push(entry.path().to_owned());
    }
    for path in expected.iter().rev() {
        op.delete(path).await.unwrap();
    }
    expected.sort();
    actual.sort();
    assert_eq!(actual, expected);
}
