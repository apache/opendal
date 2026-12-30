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

mod api;
pub use api::Execute;
pub(crate) use api::Task;
pub(crate) use api::TaskHandle;

mod executor;
pub use executor::Executor;

#[cfg(test)]
pub(crate) fn test_executor() -> Executor {
    Executor::with(TestExecutor)
}

#[cfg(test)]
struct TestExecutor;

#[cfg(test)]
impl Execute for TestExecutor {
    fn execute(&self, f: crate::raw::BoxedStaticFuture<()>) {
        let _handle = tokio::task::spawn(f);
    }

    fn sleep(&self, duration: std::time::Duration) -> Option<crate::raw::BoxedStaticFuture<()>> {
        Some(Box::pin(tokio::time::sleep(duration)))
    }
}
