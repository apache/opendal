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

#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
#![deny(missing_docs)]

mod backend;
mod config;
mod core;
mod deleter;
mod reader;
mod writer;

use std::io::Read;
use std::ops::Deref;

use foyer::Code;
use foyer::Result as FoyerResult;

use opendal_core::Buffer;

pub use backend::FoyerBuilder as Foyer;
pub use config::FoyerConfig;

/// URI scheme used for service registration and scheme-driven construction.
pub const FOYER_SCHEME: &str = "foyer";

fn read_len_prefixed_bytes(reader: &mut impl Read) -> FoyerResult<Vec<u8>> {
    let mut len_bytes = [0u8; 8];
    reader.read_exact(&mut len_bytes)?;
    let raw_len = u64::from_le_bytes(len_bytes);
    let len = usize::try_from(raw_len).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("encoded length {raw_len} exceeds platform usize::MAX"),
        )
    })?;

    let mut buf = Vec::new();
    let read = reader.by_ref().take(raw_len).read_to_end(&mut buf)?;
    if read != len {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!("expected {len} bytes, got {read}"),
        )
        .into());
    }

    Ok(buf)
}

/// [`FoyerKey`] is a key for the foyer cache.
///
/// It implements foyer's [`Code`] trait directly, so the service does not depend on
/// foyer's `serde` feature (and its bincode dependency).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FoyerKey {
    /// The path of the key.
    pub path: String,
}

impl Code for FoyerKey {
    fn encode(&self, writer: &mut impl std::io::Write) -> FoyerResult<()> {
        let path = self.path.as_bytes();
        writer.write_all(&(path.len() as u64).to_le_bytes())?;
        writer.write_all(path)?;
        Ok(())
    }

    fn decode(reader: &mut impl std::io::Read) -> FoyerResult<Self>
    where
        Self: Sized,
    {
        let buf = read_len_prefixed_bytes(reader)?;
        let path = String::from_utf8(buf)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        Ok(FoyerKey { path })
    }

    fn estimated_size(&self) -> usize {
        8 + self.path.len()
    }
}

/// [`FoyerValue`] is a wrapper around `Buffer` that implements the `Code` trait.
#[derive(Debug)]
pub struct FoyerValue(pub Buffer);

impl Deref for FoyerValue {
    type Target = Buffer;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Code for FoyerValue {
    fn encode(&self, writer: &mut impl std::io::Write) -> FoyerResult<()> {
        let len = self.0.len() as u64;
        writer.write_all(&len.to_le_bytes())?;
        std::io::copy(&mut self.0.clone(), writer)?;
        Ok(())
    }

    fn decode(reader: &mut impl std::io::Read) -> FoyerResult<Self>
    where
        Self: Sized,
    {
        let buffer = read_len_prefixed_bytes(reader)?;
        Ok(FoyerValue(buffer.into()))
    }

    fn estimated_size(&self) -> usize {
        8 + self.0.len()
    }
}

/// Register this service's URI scheme or schemes with an operator registry.
///
/// Registration enables scheme-driven construction through
/// [`opendal_core::Operator::from_uri`] and
/// [`opendal_core::Operator::via_iter`]. Direct construction through
/// [`opendal_core::Operator::new`] does not require registration.
pub fn register_foyer_service(registry: &opendal_core::OperatorRegistry) {
    registry.register::<Foyer>(FOYER_SCHEME);
}

#[cfg(test)]
mod tests {
    use foyer::{
        BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCacheBuilder, RecoverMode,
    };
    use opendal_core::ErrorKind;
    use opendal_core::Operator;
    use size::consts::MiB;

    use super::*;

    fn key(i: u8) -> String {
        format!("obj-{i}")
    }

    fn value(i: u8) -> Vec<u8> {
        vec![i; 1024]
    }

    #[tokio::test]
    async fn test_basic_operations() {
        let dir = tempfile::tempdir().unwrap();

        let cache = HybridCacheBuilder::new()
            .memory(10)
            .with_shards(1)
            .storage()
            .with_engine_config(
                BlockEngineConfig::new(
                    FsDeviceBuilder::new(dir.path())
                        .with_capacity(16 * MiB as usize)
                        .build()
                        .unwrap(),
                )
                .with_block_size(MiB as usize),
            )
            .with_recover_mode(RecoverMode::None)
            .build()
            .await
            .unwrap();

        let op = Operator::new(Foyer::new().cache(cache)).unwrap();

        // Write some data
        for i in 0..10 {
            op.write(&key(i), value(i)).await.unwrap();
        }

        // Read back
        for i in 0..10 {
            let buf = op.read(&key(i)).await.unwrap();
            assert_eq!(buf.to_vec(), value(i));
        }

        // Stat
        for i in 0..10 {
            let meta = op.stat(&key(i)).await.unwrap();
            assert_eq!(meta.content_length(), 1024);
        }

        // Delete
        for i in 0..10 {
            op.delete(&key(i)).await.unwrap();
        }

        // Verify deleted
        for i in 0..10 {
            let res = op.read(&key(i)).await;
            assert!(res.is_err(), "should fail to read deleted file");
        }
    }

    #[tokio::test]
    async fn test_range_read() {
        let dir = tempfile::tempdir().unwrap();

        let cache = HybridCacheBuilder::new()
            .memory(1024 * 1024)
            .with_shards(1)
            .storage()
            .with_engine_config(
                BlockEngineConfig::new(
                    FsDeviceBuilder::new(dir.path())
                        .with_capacity(16 * MiB as usize)
                        .build()
                        .unwrap(),
                )
                .with_block_size(MiB as usize),
            )
            .with_recover_mode(RecoverMode::None)
            .build()
            .await
            .unwrap();

        let op = Operator::new(Foyer::new().cache(cache)).unwrap();

        let data: Vec<u8> = (0..100).collect();
        op.write("test", data.clone()).await.unwrap();

        // Range read
        let buf = op.read_with("test").range(10..20).await.unwrap();
        assert_eq!(buf.to_vec(), data[10..20]);

        let err = op.read_with("test").range(95..105).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unexpected);
        assert_eq!(err.message(), "reader got too little data");

        let err = op.read_with("test").range(100..105).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::RangeNotSatisfied);

        let buf = op.read_with("test").range(95..105).limit(10).await.unwrap();
        assert_eq!(buf.to_vec(), data[95..]);

        let buf = op.read_with("test").range(100..).await.unwrap();
        assert!(buf.is_empty());

        let buf = op.read_with("test").range(200..).await.unwrap();
        assert!(buf.is_empty());

        let buf = op.read_with("test").range(200..200).await.unwrap();
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn test_auto_cache_memory_budget_counts_path_and_value_bytes() {
        let op = Operator::new(Foyer::new().root("cache").memory(24)).unwrap();
        op.write("é", "abc").await.unwrap();
        assert_eq!(op.read("é").await.unwrap().to_vec(), b"abc");

        // The stored paths "cache/é" and "cache/b" and their values weigh 25 bytes together.
        op.write("b", "1234567").await.unwrap();
        assert_eq!(op.read("b").await.unwrap().to_vec(), b"1234567");
        let err = op
            .read("é")
            .await
            .expect_err("the memory budget must evict the first entry");
        assert_eq!(err.kind(), ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn test_hybrid_cache_via_config() {
        let dir = tempfile::tempdir().unwrap();

        // Test using the builder API with disk configuration
        let op = Operator::new(
            Foyer::new()
                .memory(1024 * 1024) // 1MB memory
                .disk_path(dir.path().to_str().unwrap())
                .disk_capacity(16 * 1024 * 1024) // 16MB disk
                .disk_file_size(1024 * 1024) // 1MB per file
                .recover_mode("none")
                .shards(1),
        )
        .unwrap();

        // Write some data
        for i in 0..5 {
            op.write(&key(i), value(i)).await.unwrap();
        }

        // Read back
        for i in 0..5 {
            let buf = op.read(&key(i)).await.unwrap();
            assert_eq!(buf.to_vec(), value(i));
        }

        // Delete
        for i in 0..5 {
            op.delete(&key(i)).await.unwrap();
        }
    }

    fn io_error_kind(err: &foyer::Error) -> Option<std::io::ErrorKind> {
        let mut source = std::error::Error::source(err);
        while let Some(err) = source {
            if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
                return Some(io_err.kind());
            }
            source = err.source();
        }
        None
    }

    #[test]
    fn test_foyer_code_round_trip_and_stream_boundary() {
        use std::io::Cursor;

        let cases = [
            ("", Vec::new()),
            ("simple/key", b"hello foyer".to_vec()),
            ("unicode/path/🚀", vec![0xab; 16 * 1024]),
        ];

        for (path, payload) in cases {
            let key = FoyerKey {
                path: path.to_string(),
            };
            let val = FoyerValue(Buffer::from(payload.clone()));

            let mut encoded = Vec::new();
            key.encode(&mut encoded).unwrap();
            val.encode(&mut encoded).unwrap();
            encoded.extend_from_slice(b"trailing");

            let mut cursor = Cursor::new(&encoded);
            let decoded_key = FoyerKey::decode(&mut cursor).unwrap();
            let decoded_val = FoyerValue::decode(&mut cursor).unwrap();

            assert_eq!(decoded_key, key);
            assert_eq!(decoded_val.to_vec(), payload);

            let mut rest = Vec::new();
            cursor.read_to_end(&mut rest).unwrap();
            assert_eq!(rest, b"trailing");
        }
    }

    #[test]
    fn test_foyer_decode_rejects_truncated_and_huge_lengths() {
        use std::io::Cursor;

        let short_header = [1u8, 2, 3];
        assert_eq!(
            io_error_kind(&FoyerKey::decode(&mut Cursor::new(&short_header)).unwrap_err()),
            Some(std::io::ErrorKind::UnexpectedEof),
        );
        assert_eq!(
            io_error_kind(&FoyerValue::decode(&mut Cursor::new(&short_header)).unwrap_err()),
            Some(std::io::ErrorKind::UnexpectedEof),
        );

        let lengths = [
            16u64,
            u64::from(u32::MAX) + 1,
            1u64 << 40,
            isize::MAX as u64,
            u64::MAX,
        ];

        for raw_len in lengths {
            let expected_kind = if usize::try_from(raw_len).is_ok() {
                std::io::ErrorKind::UnexpectedEof
            } else {
                std::io::ErrorKind::InvalidData
            };

            for partial in [&b""[..], &b"abc"[..]] {
                let mut data = Vec::with_capacity(8 + partial.len());
                data.extend_from_slice(&raw_len.to_le_bytes());
                data.extend_from_slice(partial);

                let key_err = FoyerKey::decode(&mut Cursor::new(&data)).unwrap_err();
                assert_eq!(
                    io_error_kind(&key_err),
                    Some(expected_kind),
                    "FoyerKey::decode failed with unexpected error for raw_len={raw_len}, partial_len={}: {key_err:?}",
                    partial.len(),
                );

                let val_err = FoyerValue::decode(&mut Cursor::new(&data)).unwrap_err();
                assert_eq!(
                    io_error_kind(&val_err),
                    Some(expected_kind),
                    "FoyerValue::decode failed with unexpected error for raw_len={raw_len}, partial_len={}: {val_err:?}",
                    partial.len(),
                );
            }
        }
    }

    #[test]
    fn test_foyer_key_decode_rejects_invalid_utf8() {
        use std::io::Cursor;

        let mut data = Vec::new();
        data.extend_from_slice(&2u64.to_le_bytes());
        data.extend_from_slice(&[0xff, 0xfe]);

        let err = FoyerKey::decode(&mut Cursor::new(&data)).unwrap_err();
        assert_eq!(io_error_kind(&err), Some(std::io::ErrorKind::InvalidData));
    }
}
