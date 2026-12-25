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

use jni::EnvUnowned;
use jni::objects::{JClass, JObject, JString};
use jni::sys::jlong;
use opendal::blocking;

use crate::convert;
use crate::error::ThrowException;

struct OperatorLister {
    lister: blocking::Lister,
    // A Tokio Handle alone does not keep the runtime alive. Drop the operator
    // (which owns the Java executor) after the lister, even on early close.
    _operator: blocking::Operator,
}

/// # Safety
///
/// `op` must point to a live blocking operator for the duration of this call.
#[unsafe(no_mangle)]
pub unsafe extern "system" fn Java_org_apache_opendal_Operator_createLister<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    op: *const blocking::Operator,
    path: JString<'local>,
    options: JObject<'local>,
) -> jlong {
    env.with_env(|env| -> crate::Result<_> {
        let op = unsafe { &*op };
        let path = convert::jstring_to_string(env, &path)?;
        let options = crate::make_list_options(env, &options)?;
        let lister = OperatorLister {
            lister: op.lister_options(&path, options)?,
            _operator: op.clone(),
        };
        Ok(Box::into_raw(Box::new(lister)) as jlong)
    })
    .resolve::<ThrowException>()
}

/// # Safety
///
/// The caller must hold exclusive access to the live lister throughout this call.
#[unsafe(no_mangle)]
unsafe extern "system" fn Java_org_apache_opendal_OperatorLister_nextEntry<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    lister: *mut OperatorLister,
) -> JObject<'local> {
    env.with_env(|env| -> crate::Result<_> {
        let lister = unsafe { &mut *lister };
        match lister.lister.next() {
            Some(entry) => crate::make_entry(env, entry?),
            None => Ok(JObject::null()),
        }
    })
    .resolve::<ThrowException>()
}

/// # Safety
///
/// The caller must own the live lister and never use it again.
#[unsafe(no_mangle)]
unsafe extern "system" fn Java_org_apache_opendal_OperatorLister_disposeLister<'local>(
    mut env: EnvUnowned<'local>,
    _: JClass<'local>,
    lister: *mut OperatorLister,
) {
    env.with_env(|_| -> crate::Result<()> {
        unsafe { drop(Box::from_raw(lister)) };
        Ok(())
    })
    .resolve::<ThrowException>()
}
