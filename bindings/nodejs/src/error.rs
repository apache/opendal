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

use std::ffi::CStr;
use std::ptr;

use napi::bindgen_prelude::*;
use napi::sys;

/// A pending call can fail in argument validation or in OpenDAL.
pub(crate) enum CallError {
    Napi(Error),
    Storage(opendal::Error),
}

impl From<Error> for CallError {
    fn from(err: Error) -> Self {
        Self::Napi(err)
    }
}

impl From<opendal::Error> for CallError {
    fn from(err: opendal::Error) -> Self {
        Self::Storage(err)
    }
}

impl From<std::io::Error> for CallError {
    fn from(err: std::io::Error) -> Self {
        // Both reader adapters wrap the original storage error in io::Error.
        match err.downcast::<opendal::Error>() {
            Ok(err) => Self::Storage(err),
            Err(err) => Self::Napi(Error::from_reason(err.to_string())),
        }
    }
}

pub(crate) fn format_napi_error<E: Into<CallError>>(env: &Env) -> impl FnOnce(E) -> Error + '_ {
    move |err| match err.into() {
        CallError::Napi(err) => err,
        CallError::Storage(err) => {
            let message = err.to_string();
            create_error(env, &message, &err).unwrap_or_else(|_| Error::from_reason(message))
        }
    }
}

fn data_property(name: &'static CStr, value: sys::napi_value) -> sys::napi_property_descriptor {
    sys::napi_property_descriptor {
        utf8name: name.as_ptr().cast(),
        name: ptr::null_mut(),
        method: None,
        getter: None,
        setter: None,
        value,
        attributes: sys::PropertyAttributes::writable
            | sys::PropertyAttributes::enumerable
            | sys::PropertyAttributes::configurable,
        data: ptr::null_mut(),
    }
}

fn create_error(env: &Env, message: &str, err: &opendal::Error) -> Result<Error> {
    let error = env.create_error(Error::from_reason(message))?;
    let status = if err.is_temporary() {
        "Temporary"
    } else if err.is_persistent() {
        "Persistent"
    } else {
        "Permanent"
    };
    let raw_env = env.raw();
    // SAFETY: `raw_env` is a valid JS-thread environment for this call, and every descriptor's
    // `utf8name` points to a `'static` NUL-terminated C string while its `value` stays rooted in
    // the active handle scope for the duration of `napi_define_properties`.
    let descriptors = [
        data_property(c"kind", unsafe {
            ToNapiValue::to_napi_value(raw_env, err.kind().into_static())?
        }),
        data_property(c"status", unsafe {
            ToNapiValue::to_napi_value(raw_env, status)?
        }),
        data_property(c"isTemporary", unsafe {
            ToNapiValue::to_napi_value(raw_env, err.is_temporary())?
        }),
        data_property(c"isPersistent", unsafe {
            ToNapiValue::to_napi_value(raw_env, err.is_persistent())?
        }),
        data_property(c"isPermanent", unsafe {
            ToNapiValue::to_napi_value(raw_env, err.is_permanent())?
        }),
    ];
    // SAFETY: `error.raw()` is a live JS Error object in `raw_env` and `descriptors` is valid for
    // `descriptors.len()` entries.
    napi::check_status!(unsafe {
        sys::napi_define_properties(
            raw_env,
            error.raw(),
            descriptors.len(),
            descriptors.as_ptr(),
        )
    })?;
    // SAFETY: `error.raw()` is a live JS Error handle in `raw_env`. Throwing it directly and
    // returning `Status::PendingException` lets napi-rs surface the exact object for both sync
    // throws (`throw_into`) and async rejections (`settle_deferred`) without allocating a
    // `napi_ref` or running user JavaScript (`Error.prototype.toString` / `cause` getters).
    napi::check_status!(unsafe { sys::napi_throw(raw_env, error.raw()) })?;
    Ok(Error::from_status(Status::PendingException))
}
