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

use crate::Result;
use jni::Env;
use jni::jni_sig;
use jni::jni_str;
use jni::objects::JByteArray;
use jni::objects::JMap;
use jni::objects::JObject;
use jni::objects::JObjectArray;
use jni::objects::JString;
use jni::objects::JValue;
use jni::strings::JNIString;
use jni::sys::jint;
use jni::sys::jlong;
use opendal::Timestamp;
use opendal::raw::Duration;
use opendal::{BytesRange, EntryMode, Error, ErrorKind, Metadata, MetadataBuilder};
use std::collections::HashMap;
use std::ops::Bound;

pub(crate) fn limit_to_jlong(limit: Option<u64>) -> jlong {
    limit.map_or(-1, |value| i64::try_from(value).unwrap_or(i64::MAX))
}

pub(crate) fn jmap_to_hashmap(env: &mut Env, params: &JObject) -> Result<HashMap<String, String>> {
    let map = env.new_cast_local_ref::<JMap>(params)?;
    let mut iter = map.iter(env)?;

    let mut result: HashMap<String, String> = HashMap::new();
    loop {
        // Each iteration creates several local references. Release them per
        // iteration so a large map does not exhaust the JNI local reference
        // table.
        let has_next = env.with_local_frame(8, |env| -> Result<bool> {
            let Some(entry) = iter.next(env)? else {
                return Ok(false);
            };
            let k = entry.key(env)?;
            let v = entry.value(env)?;
            let k = cast_map_string(env, k, "key")?;
            let v = cast_map_string(env, v, "value")?;
            result.insert(k.mutf8_chars(env)?.into(), v.mutf8_chars(env)?.into());
            Ok(true)
        })?;
        if !has_next {
            break;
        }
    }

    Ok(result)
}

fn cast_map_string<'local>(
    env: &Env<'_>,
    obj: JObject<'local>,
    role: &str,
) -> Result<JString<'local>> {
    if obj.is_null() {
        return Err(Error::new(
            ErrorKind::ConfigInvalid,
            format!("map {role} must not be null"),
        )
        .into());
    }
    env.cast_local::<JString>(obj).map_err(|err| match err {
        jni::errors::Error::WrongObjectType => Error::new(
            ErrorKind::ConfigInvalid,
            format!("map {role} must be java.lang.String"),
        )
        .into(),
        other => other.into(),
    })
}

pub(crate) fn hashmap_to_jmap<'a, K: AsRef<str>, V: AsRef<str>>(
    env: &mut Env<'a>,
    map: impl IntoIterator<Item = (K, V)>,
) -> Result<JObject<'a>> {
    let map_object = env.new_object(jni_str!("java/util/HashMap"), jni_sig!("()V"), &[])?;
    let jmap = env.new_cast_local_ref::<JMap>(&map_object)?;
    for (k, v) in map {
        // The key and value strings are only needed until `put` returns. Scope
        // them per entry so a large map does not exhaust the JNI local
        // reference table.
        env.with_local_frame(4, |env| -> Result<()> {
            let key = env.new_string(k.as_ref())?;
            let value = env.new_string(v.as_ref())?;
            jmap.put(env, &key, &value)?;
            Ok(())
        })?;
    }
    Ok(map_object)
}

pub(crate) fn string_to_jstring<'a>(env: &mut Env<'a>, s: Option<&str>) -> Result<JObject<'a>> {
    s.map_or_else(|| Ok(JObject::null()), |v| Ok(env.new_string(v)?.into()))
}

pub(crate) fn option_bool_to_jboolean_object<'a>(
    env: &mut Env<'a>,
    value: Option<bool>,
) -> Result<JObject<'a>> {
    let Some(value) = value else {
        return Ok(JObject::null());
    };
    Ok(env
        .call_static_method(
            jni_str!("java/lang/Boolean"),
            jni_str!("valueOf"),
            jni_sig!("(Z)Ljava/lang/Boolean;"),
            &[JValue::Bool(value)],
        )?
        .l()?)
}

pub(crate) fn entry_mode_to_jint(mode: EntryMode) -> jint {
    match mode {
        EntryMode::FILE => 0,
        EntryMode::DIR => 1,
        EntryMode::Unknown => 2,
    }
}

pub(crate) fn timestamp_to_jinstant<'a>(
    env: &mut Env<'a>,
    timestamp: Option<Timestamp>,
) -> Result<JObject<'a>> {
    let Some(timestamp) = timestamp else {
        return Ok(JObject::null());
    };

    Ok(env
        .call_static_method(
            jni_str!("java/time/Instant"),
            jni_str!("ofEpochSecond"),
            jni_sig!("(JJ)Ljava/time/Instant;"),
            &[
                JValue::Long(timestamp.as_second()),
                JValue::Long(timestamp.subsec_nanosecond() as jlong),
            ],
        )?
        .l()?)
}

pub(crate) fn read_bool_field(env: &mut Env<'_>, obj: &JObject, field: &str) -> Result<bool> {
    Ok(env
        .get_field(obj, JNIString::new(field), jni_sig!("Z"))?
        .z()?)
}

pub(crate) fn read_int64_field(env: &mut Env<'_>, obj: &JObject, field: &str) -> Result<i64> {
    Ok(env
        .get_field(obj, JNIString::new(field), jni_sig!("J"))?
        .j()?)
}

pub(crate) fn read_int_field(env: &mut Env<'_>, obj: &JObject, field: &str) -> Result<i32> {
    Ok(env
        .get_field(obj, JNIString::new(field), jni_sig!("I"))?
        .i()?)
}

pub(crate) fn read_string_field(
    env: &mut Env<'_>,
    obj: &JObject,
    field: &str,
) -> Result<Option<String>> {
    let result = env
        .get_field(obj, JNIString::new(field), jni_sig!("Ljava/lang/String;"))?
        .l()?;
    if result.is_null() {
        Ok(None)
    } else {
        let result = env.cast_local::<JString>(result)?;
        Ok(Some(jstring_to_string(env, &result)?))
    }
}

pub(crate) fn read_bytes_field(
    env: &mut Env<'_>,
    obj: &JObject,
    field: &str,
) -> Result<Option<Vec<u8>>> {
    let result = env
        .get_field(obj, JNIString::new(field), jni_sig!("[B"))?
        .l()?;
    if result.is_null() {
        Ok(None)
    } else {
        let result = env.cast_local::<JByteArray>(result)?;
        Ok(Some(env.convert_byte_array(result)?))
    }
}

pub(crate) fn read_map_field(
    env: &mut Env<'_>,
    obj: &JObject,
    field: &str,
) -> Result<Option<HashMap<String, String>>> {
    let result = env
        .get_field(obj, JNIString::new(field), jni_sig!("Ljava/util/Map;"))?
        .l()?;
    if result.is_null() {
        Ok(None)
    } else {
        Ok(Some(jmap_to_hashmap(env, &result)?))
    }
}

pub(crate) fn read_positive_jint_to_usize(
    env: &mut Env<'_>,
    options: &JObject,
    field: &str,
    invalid_kind: ErrorKind,
) -> Result<usize> {
    let value = read_int_field(env, options, field)?;
    if value <= 0 {
        return Err(Error::new(invalid_kind, format!("{field} must be positive")).into());
    }
    Ok(usize::try_from(value)
        .map_err(|_| Error::new(invalid_kind, format!("{field} is too large")))?)
}

pub(crate) fn read_non_negative_jint_to_usize(
    env: &mut Env<'_>,
    options: &JObject,
    field: &str,
) -> Result<usize> {
    let value = read_int_field(env, options, field)?;
    Ok(usize::try_from(value).map_err(|_| {
        Error::new(
            ErrorKind::ConfigInvalid,
            format!("{field} must be non-negative"),
        )
    })?)
}

pub(crate) fn read_jlong_field_to_usize(
    env: &mut Env<'_>,
    options: &JObject,
    field: &str,
    invalid_kind: ErrorKind,
) -> Result<Option<usize>> {
    match read_int64_field(env, options, field)? {
        -1 => Ok(None),
        value if value > 0 => Ok(Some(usize::try_from(value).map_err(|_| {
            Error::new(invalid_kind, format!("{field} is too large: {value}"))
        })?)),
        value => Err(Error::new(
            invalid_kind,
            format!("{field} must be -1 or positive, instead got: {value}"),
        )
        .into()),
    }
}

pub(crate) fn read_non_negative_jlong_to_u64(
    env: &mut Env<'_>,
    options: &JObject,
    field: &str,
) -> Result<Option<u64>> {
    match read_int64_field(env, options, field)? {
        -1 => Ok(None),
        value => Ok(Some(u64::try_from(value).map_err(|_| {
            Error::new(
                ErrorKind::ConfigInvalid,
                format!("{field} must be -1 or non-negative"),
            )
        })?)),
    }
}

pub(crate) fn read_duration_field(
    env: &mut Env<'_>,
    options: &JObject,
    field: &str,
) -> Result<Option<Duration>> {
    let duration = env
        .get_field(
            options,
            JNIString::new(field),
            jni_sig!("Ljava/time/Duration;"),
        )?
        .l()?;
    if duration.is_null() {
        return Ok(None);
    }

    let seconds = env
        .call_method(&duration, jni_str!("getSeconds"), jni_sig!("()J"), &[])?
        .j()?;
    let nanos = env
        .call_method(&duration, jni_str!("getNano"), jni_sig!("()I"), &[])?
        .i()?;
    if seconds < 0 || (seconds == 0 && nanos <= 0) {
        return Err(Error::new(
            ErrorKind::ConfigInvalid,
            format!("{field} must be a positive duration"),
        )
        .into());
    }
    let secs = u64::try_from(seconds)
        .map_err(|_| Error::new(ErrorKind::ConfigInvalid, "invalid duration seconds"))?;
    let subsec_nanos = u32::try_from(nanos)
        .ok()
        .filter(|&value| value < 1_000_000_000)
        .ok_or_else(|| Error::new(ErrorKind::ConfigInvalid, "invalid duration nanoseconds"))?;
    Ok(Some(Duration::new(secs, subsec_nanos)))
}

pub(crate) fn read_instant_field_to_timestamp(
    env: &mut Env<'_>,
    obj: &JObject,
    field: &str,
) -> Result<Option<opendal::Timestamp>> {
    let result = env
        .get_field(obj, JNIString::new(field), jni_sig!("Ljava/time/Instant;"))?
        .l()?;
    if result.is_null() {
        return Ok(None);
    }

    let epoch_second = env
        .call_method(&result, jni_str!("getEpochSecond"), jni_sig!("()J"), &[])?
        .j()?;
    let nano = env
        .call_method(&result, jni_str!("getNano"), jni_sig!("()I"), &[])?
        .i()?;
    match opendal::Timestamp::new(epoch_second, nano) {
        Ok(ts) => Ok(Some(ts)),
        Err(err) => Err(Error::new(
            ErrorKind::Unexpected,
            format!("invalid timestamp: seconds={epoch_second}, nanos={nano}"),
        )
        .set_source(err)
        .into()),
    }
}

pub(crate) fn read_metadata_condition_field(
    env: &mut Env<'_>,
    options: &JObject,
    field: &str,
) -> Result<Option<Metadata>> {
    let metadata = env
        .get_field(
            options,
            JNIString::new(field),
            jni_sig!("Lorg/apache/opendal/Metadata;"),
        )?
        .l()?;
    if metadata.is_null() {
        return Ok(None);
    }

    // Conditional operations use only the version and ETag from the snapshot.
    let mut builder = MetadataBuilder::unknown();
    if let Some(version) = read_string_field(env, &metadata, "version")? {
        builder.version(version);
    }
    if let Some(etag) = read_string_field(env, &metadata, "etag")? {
        builder.etag(etag);
    }
    Ok(Some(builder.build()))
}

pub(crate) fn read_range_fields(env: &mut Env<'_>, options: &JObject) -> Result<BytesRange> {
    let offset = read_int64_field(env, options, "offset")?;
    let length = read_int64_field(env, options, "length")?;
    Ok(offset_length_to_range(offset, length)?.into())
}

pub(crate) fn offset_length_to_range(offset: i64, length: i64) -> Result<(Bound<u64>, Bound<u64>)> {
    let offset = u64::try_from(offset)
        .map_err(|_| Error::new(ErrorKind::RangeNotSatisfied, "offset must be non-negative"))?;

    match length {
        -1 => Ok((Bound::Included(offset), Bound::Unbounded)),
        _ => match u64::try_from(length) {
            Ok(length) => match offset.checked_add(length) {
                Some(end) => Ok((Bound::Included(offset), Bound::Excluded(end))),
                None => Err(Error::new(
                    ErrorKind::RangeNotSatisfied,
                    "offset + length causes overflow",
                )
                .into()),
            },
            Err(_) => {
                Err(Error::new(ErrorKind::RangeNotSatisfied, "length must be non-negative").into())
            }
        },
    }
}

pub(crate) fn bytes_to_jbytearray<'a>(
    env: &mut Env<'a>,
    bytes: impl AsRef<[u8]>,
) -> Result<JByteArray<'a>> {
    let bytes = bytes.as_ref();
    let res = env.byte_array_from_slice(bytes)?;
    Ok(res)
}

pub(crate) fn jstring_to_string(env: &mut Env, s: &JString) -> Result<String> {
    Ok(s.mutf8_chars(env)?.into())
}

pub(crate) fn read_string_array(
    env: &mut Env<'_>,
    array: &JObjectArray<'_, JString<'_>>,
) -> Result<Vec<String>> {
    let len = array.len(env)?;
    let mut result = Vec::with_capacity(len);
    for index in 0..len {
        // Release per-element local references so large source lists do not
        // exhaust the JNI local reference table.
        env.with_local_frame(8, |env| -> Result<()> {
            let element = array.get_element(env, index)?;
            if element.is_null() {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    format!("sources[{index}] must not be null"),
                )
                .into());
            }
            result.push(jstring_to_string(env, &element)?);
            Ok(())
        })?;
    }
    Ok(result)
}

pub(crate) fn read_compose_sources(
    env: &mut Env<'_>,
    array: &JObjectArray<'_>,
) -> Result<Vec<(String, opendal::options::ComposeSourceOptions)>> {
    let len = array.len(env)?;
    let mut result = Vec::with_capacity(len);
    for index in 0..len {
        // Release per-element local references so large source lists do not
        // exhaust the JNI local reference table.
        env.with_local_frame(16, |env| -> Result<()> {
            let source = array.get_element(env, index)?;
            if source.is_null() {
                return Err(Error::new(
                    ErrorKind::ConfigInvalid,
                    format!("sources[{index}] must not be null"),
                )
                .into());
            }
            let path = read_string_field(env, &source, "path")?.ok_or_else(|| {
                Error::new(
                    ErrorKind::ConfigInvalid,
                    format!("sources[{index}].path must not be null"),
                )
            })?;
            let options_obj = env
                .get_field(
                    &source,
                    jni_str!("options"),
                    jni_sig!("Lorg/apache/opendal/ComposeSourceOptions;"),
                )?
                .l()?;
            let options = if options_obj.is_null() {
                opendal::options::ComposeSourceOptions::default()
            } else {
                crate::make_compose_source_options(env, &options_obj)?
            };
            result.push((path, options));
            Ok(())
        })?;
    }
    Ok(result)
}
