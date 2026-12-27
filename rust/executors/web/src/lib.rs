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
#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
#![deny(missing_docs)]

use std::time::Duration;

use gloo_timers::future::TimeoutFuture;
use opendal_core::Execute;
use opendal_core::raw::BoxedStaticFuture;

/// `setTimeout` stores its delay as a signed 32-bit integer and fires
/// immediately when the delay overflows.
const MAX_DELAY_MS: u128 = i32::MAX as u128;

/// Runs OpenDAL background tasks and timers on the JavaScript event loop.
///
/// [`Execute::sleep`] schedules a `setTimeout` timer when called. Dropping the
/// returned future before it completes cancels the timer with `clearTimeout`.
#[derive(Clone, Debug, Default)]
pub struct WebExecutor {}

impl Execute for WebExecutor {
    fn execute(&self, f: BoxedStaticFuture<()>) {
        wasm_bindgen_futures::spawn_local(f);
    }

    fn sleep(&self, duration: Duration) -> Option<BoxedStaticFuture<()>> {
        // Round up so the timer does not fire before `duration` elapses.
        let mut remaining = duration.as_nanos().div_ceil(1_000_000);
        let first = next_timer(&mut remaining);
        Some(Box::pin(async move {
            first.await;
            while remaining > 0 {
                next_timer(&mut remaining).await;
            }
        }))
    }
}

/// Schedule the longest timer that fits in `remaining` and deduct its delay.
fn next_timer(remaining: &mut u128) -> TimeoutFuture {
    let delay = (*remaining).min(MAX_DELAY_MS);
    *remaining -= delay;
    TimeoutFuture::new(delay as u32)
}
