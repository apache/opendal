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

use anyhow::Result;
use opendal as od;

use super::ffi;

pub struct Deleter(pub od::blocking::Deleter);

impl Deleter {
    pub fn remove(&mut self, path: &str) -> Result<()> {
        self.0.delete(path)?;
        Ok(())
    }

    pub fn remove_options(&mut self, path: &str, opts: ffi::FfiDeleteOptions) -> Result<()> {
        let opts: od::options::DeleteOptions = opts.into();
        self.0.delete((path.to_owned(), opts))?;
        Ok(())
    }

    pub fn close(&mut self) -> Result<()> {
        self.0.close()?;
        Ok(())
    }
}
