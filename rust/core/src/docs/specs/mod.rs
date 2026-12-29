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

#![doc = include_str!("README.md")]

/// The portable contract for checksum metadata and verification.
#[doc = include_str!("checksum.md")]
pub mod checksum {}

/// The portable contract for conditional operations.
#[doc = include_str!("conditional-operations.md")]
pub mod conditional_operations {}

/// The portable contract for resuming a listing.
#[doc = include_str!("list-resumption.md")]
pub mod list_resumption {}

#[doc = include_str!("write-resumption.md")]
pub mod write_resumption {}

/// The portable contract for owned metadata and result completion.
#[doc = include_str!("metadata.md")]
pub mod metadata {}

/// The portable contract for registry-based operator configuration.
#[doc = include_str!("operator-configuration.md")]
pub mod operator_configuration {}

/// The portable contract for path normalization and directory semantics.
#[doc = include_str!("paths-and-directories.md")]
pub mod paths_and_directories {}
