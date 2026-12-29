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

//! dav-server-opendalfs is an dav-server implementation using opendal.
//!
//! This crate can help you to access ANY storage services with the same webdav API.
//!
//! Use the re-exported [`dav_server`] crate to access the version used by this integration.
//!
//! ## `PUT` parent collection checks
//!
//! Per [RFC 4918 §9.7.1](https://www.rfc-editor.org/rfc/rfc4918#section-9.7.1), creating a new
//! nested resource with `PUT` when its parent collection does not exist returns `409 Conflict`
//! on all backends (including backends without `create_dir`). Callers should create the parent
//! collection first where `create_dir` is supported, or ensure the prefix already exists.
//! Overwriting an existing nested resource continues to succeed even when the backend cannot
//! detect the parent collection.
//!
//! ```
//! use anyhow::Result;
//! use dav_server_opendalfs::dav_server::davpath::DavPath;
//! use dav_server_opendalfs::dav_server::fs::DavFileSystem;
//! use dav_server_opendalfs::OpendalFs;
//! use opendal_core::services::Memory;
//! use opendal_core::Operator;
//!
//! #[tokio::test]
//! async fn test() -> Result<()> {
//!     let op = Operator::new(Memory::default())?;
//!
//!     let webdavfs = OpendalFs::new(op);
//!
//!     let metadata = webdavfs
//!         .metadata(&DavPath::new("/").unwrap())
//!         .await
//!         .unwrap();
//!     println!("{}", metadata.is_dir());
//!
//!     Ok(())
//! }
//! ```

/// The `dav-server` version used by this integration.
pub use dav_server;

mod dir;
mod file;
mod metadata;
mod utils;

mod fs;
pub use fs::OpendalFs;
