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

#![cfg(all(
    feature = "services-sftp",
    feature = "layers-timeout",
    feature = "layers-retry"
))]

use std::time::Duration;

use futures::TryStreamExt;
use opendal::layers::{RetryEvent, RetryLayer, TimeoutLayer};
use opendal::services::Sftp;
use opendal::{ErrorKind, Executor, Operator};
use opendal_executor_tokio::TokioExecutor;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::time::timeout;

#[tokio::test]
async fn stalled_ssh_connection_respects_subsecond_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ssh://{}", listener.local_addr().unwrap());
    let builder = Sftp::default().endpoint(&endpoint);
    // The server sends its version and then stops during key exchange.
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.write_all(b"SSH-2.0-OpenDAL_test\r\n").await.unwrap();
        let mut received = Vec::new();
        timeout(Duration::from_secs(3), socket.read_to_end(&mut received)).await
    };
    let op = Operator::new(builder)
        .unwrap()
        .layer(TimeoutLayer::new().with_timeout(Duration::from_millis(100)));
    let (result, closed) = tokio::join!(timeout(Duration::from_secs(3), op.stat("file")), server);
    let error = result.expect("SSH connection must time out").unwrap_err();
    assert!(error.is_temporary(), "{error:?}");
    assert_eq!(error.kind(), ErrorKind::Unexpected);
    assert_eq!(error.message(), "operation timeout reached");
    // The SSH session task owns the socket, so the timeout must close it.
    closed
        .expect("the client must close the socket after the timeout")
        .unwrap();
}

// Use the key-auth fixture in fixtures/sftp/docker-compose-sftp.yml.
fn fixture_builder(endpoint: &str) -> Sftp {
    Sftp::default()
        .endpoint(endpoint)
        .user("foo")
        .key(&std::env::var("OPENDAL_SFTP_KEY").unwrap())
        .known_hosts_strategy("accept")
}

fn retry_operator(builder: Sftp) -> Operator {
    let op = Operator::new(builder).unwrap();
    let ctx = op
        .base_context()
        .with_executor(Executor::with(TokioExecutor::default()));
    op.with_context(ctx)
}

fn unique_path(name: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{name}-{}-{nanos}", std::process::id())
}

#[tokio::test]
#[ignore = "requires the real OpenSSH SFTP fixture"]
async fn open_writers_and_listers_hold_pool_capacity_until_closed() {
    const POOL_CAPACITY: usize = 64;
    let endpoint = std::env::var("OPENDAL_SFTP_ENDPOINT").unwrap();
    let op = Operator::new(fixture_builder(&endpoint).root("/upload")).unwrap();
    let limited = op
        .clone()
        .layer(TimeoutLayer::new().with_timeout(Duration::from_millis(200)));

    let base = unique_path("pool-capacity-test");
    op.create_dir(&format!("{base}/")).await.unwrap();

    // Open POOL_CAPACITY writers sequentially so every pool slot is checked out.
    let mut writers = Vec::with_capacity(POOL_CAPACITY);
    let mut paths = Vec::with_capacity(POOL_CAPACITY);
    for i in 0..POOL_CAPACITY {
        let path = format!("{base}/w-{i}.txt");
        let mut writer = op.writer(&path).await.unwrap();
        writer.write("a").await.unwrap();
        writers.push(writer);
        paths.push(path);
    }

    let err = limited
        .stat(&paths[0])
        .await
        .expect_err("pool must be exhausted while all writers are open");
    assert!(err.is_temporary(), "{err:?}");
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    assert_eq!(err.message(), "operation timeout reached");

    // Closing one writer must synchronously close its file and release its pool slot.
    let mut last_writer = writers.pop().unwrap();
    last_writer.close().await.unwrap();
    assert_eq!(op.read(paths.last().unwrap()).await.unwrap().to_vec(), b"a");
    drop(last_writer);

    for mut writer in writers {
        writer.close().await.unwrap();
    }

    // Open POOL_CAPACITY listers sequentially so every pool slot is checked out.
    let mut listers = Vec::with_capacity(POOL_CAPACITY);
    for _ in 0..POOL_CAPACITY {
        let mut lister = op.lister(&format!("{base}/")).await.unwrap();
        assert!(lister.try_next().await.unwrap().is_some());
        listers.push(lister);
    }

    let err = limited
        .stat(&paths[0])
        .await
        .expect_err("pool must be exhausted while all listers are open");
    assert!(err.is_temporary(), "{err:?}");
    assert_eq!(err.kind(), ErrorKind::Unexpected);
    assert_eq!(err.message(), "operation timeout reached");

    drop(listers);
    assert!(op.stat(&paths[0]).await.unwrap().is_file());

    for path in paths {
        op.delete(&path).await.unwrap();
    }
    op.delete(&format!("{base}/")).await.unwrap();
}

#[tokio::test]
#[ignore = "requires the real OpenSSH SFTP fixture"]
async fn sshd_replaces_stalled_pooled_connection() {
    let upstream = std::env::var("OPENDAL_SFTP_ENDPOINT").unwrap();
    let upstream = upstream.strip_prefix("ssh://").unwrap().to_owned();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ssh://{}", proxy.local_addr().unwrap());
    let (stall, stalled) = oneshot::channel();
    let (ready, confirmed) = oneshot::channel();
    let proxy = tokio::spawn(async move {
        let (mut untrusted, _) = proxy.accept().await.unwrap();
        let mut server = TcpStream::connect(&upstream).await.unwrap();
        // The client can reset the connection after it rejects the host key.
        let _ = tokio::io::copy_bidirectional(&mut untrusted, &mut server).await;

        let (mut first, _) = proxy.accept().await.unwrap();
        let mut server = TcpStream::connect(&upstream).await.unwrap();
        tokio::select! {
            result = tokio::io::copy_bidirectional(&mut first, &mut server) => {
                panic!("first SSH connection closed early: {result:?}");
            }
            _ = stalled => {}
        }
        // Leave the first socket open without forwarding any traffic to or from it.
        ready.send(()).unwrap();
        let (mut second, _) = proxy.accept().await.unwrap();
        let mut replacement = TcpStream::connect(&upstream).await.unwrap();
        tokio::io::copy_bidirectional(&mut second, &mut replacement)
            .await
            .unwrap();
    });

    let untrusted =
        Operator::new(fixture_builder(&endpoint).known_hosts_strategy("strict")).unwrap();
    let error = untrusted.stat("upload/").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert!(!error.is_temporary(), "{error:?}");
    assert!(error.to_string().contains("host key verification failed"));

    let op = retry_operator(fixture_builder(&endpoint))
        .layer(TimeoutLayer::new().with_timeout(Duration::from_secs(1)))
        .layer(
            RetryLayer::new()
                .with_min_delay(Duration::from_millis(10))
                .with_max_times(1),
        );
    assert!(op.stat("upload/").await.unwrap().is_dir());
    stall.send(()).unwrap();
    confirmed.await.unwrap();
    let metadata = timeout(Duration::from_secs(5), op.stat("upload/"))
        .await
        .expect("the timed-out stat must retire the connection before retry")
        .unwrap();
    assert!(metadata.is_dir());
    drop(op);
    proxy.abort();
    let _ = proxy.await;
}

#[tokio::test]
#[ignore = "requires the real OpenSSH SFTP fixture"]
async fn sshd_retries_the_same_directory_batch_after_timeout() {
    let endpoint = std::env::var("OPENDAL_SFTP_ENDPOINT").unwrap();
    let upstream = endpoint.strip_prefix("ssh://").unwrap().to_owned();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxied = format!("ssh://{}", proxy.local_addr().unwrap());
    let (stall, stalled) = oneshot::channel();
    let (ready, confirmed) = oneshot::channel();
    let resume = std::sync::Arc::new(tokio::sync::Notify::new());
    let retry = resume.clone();
    let proxy = tokio::spawn(async move {
        let (mut client, _) = proxy.accept().await.unwrap();
        let mut server = TcpStream::connect(upstream).await.unwrap();
        tokio::select! {
            result = tokio::io::copy_bidirectional(&mut client, &mut server) => panic!("closed early: {result:?}"),
            _ = stalled => {}
        }
        ready.send(()).unwrap();
        resume.notified().await;
        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
    });
    let setup = Operator::new(fixture_builder(&endpoint).root("/upload")).unwrap();
    let dir = format!("{}/", unique_path("list"));
    // OpenSSH returns at most 100 names per READDIR. Stall after the
    // first entry so the timeout occurs after OPENDIR has completed.
    let mut expected = vec![dir.clone()];
    for i in 0..150 {
        let path = format!("{dir}{i}");
        setup.write(&path, "data").await.unwrap();
        expected.push(path);
    }
    let op = retry_operator(fixture_builder(&proxied).root("/upload"))
        .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(1)))
        .layer(
            RetryLayer::new()
                .with_min_delay(Duration::from_millis(10))
                .with_max_times(1)
                .with_notify(move |event: RetryEvent<'_>| {
                    assert_eq!(event.err.message(), "io operation timeout reached");
                    retry.notify_one();
                }),
        );
    let mut listing = op.lister(&dir).await.unwrap();
    let mut paths = vec![listing.try_next().await.unwrap().unwrap().path().to_owned()];
    stall.send(()).unwrap();
    confirmed.await.unwrap();
    while let Some(entry) = listing.try_next().await.unwrap() {
        paths.push(entry.path().to_owned());
    }
    proxy.abort();
    let _ = proxy.await;
    for path in expected.iter().rev() {
        setup.delete(path).await.unwrap();
    }
    paths.sort();
    expected.sort();
    assert_eq!(paths, expected);
}
