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

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::ptr;

use napi::JsValue;
use napi::bindgen_prelude::*;
use napi::sys;

use crate::config_schema::{
    context_duration_fields, duration_config_fields, layer_duration_fields, map_config_fields,
};

/// Largest integer millisecond value exactly representable in IEEE 754 `f64` (`2^53 - 1`).
const MAX_SAFE_DURATION_MS: f64 = 9_007_199_254_740_991.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldKind {
    Scalar,
    Duration,
    Map,
}

pub(crate) fn parse_scheme(raw: &str) -> std::result::Result<String, &'static str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("config.scheme must not be empty");
    }
    if trimmed.contains("://") || trimmed.contains([':', '/', '?', '#']) {
        return Err(
            "config.scheme must be a bare service scheme, not a URI; use Operator.fromUri() for URIs",
        );
    }
    Ok(trimmed.to_ascii_lowercase().replace('_', "-"))
}

/// Convert a JS `camelCase` or `snake_case` config key to OpenDAL's canonical
/// lowercase `snake_case` key.
fn normalize_field_key(key: &str) -> String {
    if key.contains('_') || key.bytes().all(|b| !b.is_ascii_lowercase()) {
        return key.to_ascii_lowercase();
    }
    let mut out = String::with_capacity(key.len() + 4);
    for (i, ch) in key.chars().enumerate() {
        if ch.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push(ch);
        }
    }
    out
}

fn field_kind(
    core_key: &str,
    map_fields: &'static [&'static str],
    duration_fields: &'static [&'static str],
) -> FieldKind {
    if map_fields.contains(&core_key) {
        FieldKind::Map
    } else if duration_fields.contains(&core_key) {
        FieldKind::Duration
    } else {
        FieldKind::Scalar
    }
}

fn is_array(env: &Env, value: Unknown<'_>) -> Result<bool> {
    let mut result = false;
    // SAFETY: `env.raw()` and `value.raw()` are valid in the active JS call scope.
    napi::check_status!(unsafe { sys::napi_is_array(env.raw(), value.raw(), &mut result) })?;
    Ok(result)
}

fn is_plain_object(env: &Env, value: Unknown<'_>) -> Result<bool> {
    if value.get_type()? != ValueType::Object || is_array(env, value)? {
        return Ok(false);
    }

    let raw_env = env.raw();
    let mut proto = ptr::null_mut();
    // SAFETY: `raw_env` and `value.raw()` are valid JS handles in the current scope.
    napi::check_status!(unsafe { sys::napi_get_prototype(raw_env, value.raw(), &mut proto) })?;

    let mut proto_type = sys::ValueType::napi_undefined;
    // SAFETY: `proto` was returned by `napi_get_prototype` in `raw_env`.
    napi::check_status!(unsafe { sys::napi_typeof(raw_env, proto, &mut proto_type) })?;
    if proto_type == sys::ValueType::napi_null {
        return Ok(true);
    }

    // Creating a fresh empty object avoids looking up `globalThis.Object`.
    let empty = Object::new(env)?;
    let mut object_proto = ptr::null_mut();
    // SAFETY: `empty.raw()` is a live JS object created in `raw_env`.
    napi::check_status!(unsafe {
        sys::napi_get_prototype(raw_env, empty.raw(), &mut object_proto)
    })?;

    let mut equal = false;
    // SAFETY: Both `proto` and `object_proto` are valid JS values in `raw_env`.
    napi::check_status!(unsafe {
        sys::napi_strict_equals(raw_env, proto, object_proto, &mut equal)
    })?;
    Ok(equal)
}

fn cast_plain_object<'env>(
    env: &'env Env,
    value: Unknown<'env>,
    message: &str,
) -> Result<Object<'env>> {
    if !is_plain_object(env, value)? {
        return Err(Error::new(Status::InvalidArg, message));
    }
    // SAFETY: `is_plain_object` verified `value` is a JS object.
    unsafe { value.cast::<Object<'env>>() }
}

fn own_enumerable_keys(env: &Env, obj: &Object<'_>) -> Result<Vec<String>> {
    let raw_env = env.raw();
    let mut names = ptr::null_mut();
    // SAFETY: `raw_env` and `obj.raw()` are valid handles in the current call scope.
    napi::check_status!(unsafe {
        sys::napi_get_all_property_names(
            raw_env,
            obj.raw(),
            sys::KeyCollectionMode::own_only,
            sys::KeyFilter::enumerable | sys::KeyFilter::skip_symbols,
            sys::KeyConversion::numbers_to_strings,
            &mut names,
        )
    })?;

    // SAFETY: `napi_get_all_property_names` returns a JS Array of string keys.
    let names = unsafe { Array::from_napi_value(raw_env, names)? };
    let mut out = Vec::with_capacity(names.len() as usize);
    for i in 0..names.len() {
        out.push(names.get_element::<String>(i)?);
    }
    Ok(out)
}

fn get_own_property<'env>(env: &'env Env, obj: &Object<'env>, key: &str) -> Result<Unknown<'env>> {
    let raw_env = env.raw();
    let js_key = env.create_string(key)?;
    let mut val = ptr::null_mut();
    // SAFETY: `raw_env`, `obj.raw()`, and `js_key.raw()` are live JS handles.
    napi::check_status!(unsafe {
        sys::napi_get_property(raw_env, obj.raw(), js_key.raw(), &mut val)
    })?;
    // SAFETY: `val` was returned by `napi_get_property` in `raw_env`.
    unsafe { Unknown::from_napi_value(raw_env, val) }
}

fn get_array_element<'env>(
    env: &'env Env,
    array: Unknown<'env>,
    index: u32,
) -> Result<Unknown<'env>> {
    let raw_env = env.raw();
    let mut val = ptr::null_mut();
    // SAFETY: `raw_env` and `array.raw()` are valid JS handles in the current call scope.
    napi::check_status!(unsafe { sys::napi_get_element(raw_env, array.raw(), index, &mut val) })?;
    // SAFETY: `val` was returned by `napi_get_element` in `raw_env`.
    unsafe { Unknown::from_napi_value(raw_env, val) }
}

fn extract_required_string_key(
    env: &Env,
    obj: &Object<'_>,
    keys: &[String],
    expected_key: &str,
    owner: &str,
) -> Result<String> {
    let mut count = 0usize;
    let mut found = None;
    for raw_key in keys {
        if raw_key.eq_ignore_ascii_case(expected_key) {
            count += 1;
            if count > 1 || raw_key != expected_key {
                return Err(Error::new(
                    Status::InvalidArg,
                    format!(
                        "{owner} must specify '{expected_key}' once using lowercase '{expected_key}'"
                    ),
                ));
            }
            let val = get_own_property(env, obj, raw_key)?;
            match val.get_type()? {
                ValueType::Undefined => {
                    return Err(Error::new(
                        Status::InvalidArg,
                        format!("{owner} is missing the required '{expected_key}' key"),
                    ));
                }
                // SAFETY: `get_type()` verified `val` is a JS string.
                ValueType::String => found = Some(unsafe { val.cast::<String>()? }),
                _ => {
                    return Err(Error::new(
                        Status::InvalidArg,
                        format!("{owner} '{expected_key}' must be a string"),
                    ));
                }
            }
        }
    }

    found.ok_or_else(|| {
        Error::new(
            Status::InvalidArg,
            format!("{owner} is missing the required '{expected_key}' key"),
        )
    })
}

fn insert_unique(
    target: &mut HashMap<String, String>,
    seen: &mut HashSet<String>,
    scoped_key: String,
    core_key: &str,
    value: String,
) -> Result<()> {
    if !seen.insert(core_key.to_string()) {
        return Err(Error::new(
            Status::InvalidArg,
            format!("duplicate config option '{core_key}'"),
        ));
    }
    target.insert(scoped_key, value);
    Ok(())
}

fn format_number(value: f64) -> std::result::Result<String, &'static str> {
    if !value.is_finite() {
        return Err("config numbers must be finite");
    }
    if value == 0.0 {
        return Ok("0".to_string());
    }
    Ok(value.to_string())
}

fn format_duration_ms(ms: f64) -> std::result::Result<String, &'static str> {
    if !ms.is_finite() {
        return Err("config numbers must be finite");
    }
    if ms.abs() > MAX_SAFE_DURATION_MS {
        return Err("duration value in milliseconds is out of range");
    }
    if ms == 0.0 {
        return Ok("0ms".to_string());
    }
    if ms.fract() == 0.0 {
        return Ok(format!("{}ms", ms as i64));
    }
    let micros = ms * 1_000.0;
    if micros.fract() == 0.0 {
        return Ok(format!("{}us", micros as i128));
    }
    let nanos = (ms * 1_000_000.0).round() as i128;
    if nanos == 0 {
        Ok("0ms".to_string())
    } else {
        Ok(format!("{nanos}ns"))
    }
}

fn write_json_string(out: &mut String, input: &str) {
    out.push('"');
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn encode_json_string_map(entries: &BTreeMap<String, String>) -> String {
    let mut out = String::from("{");
    for (idx, (key, value)) in entries.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_json_string(&mut out, key);
        out.push(':');
        write_json_string(&mut out, value);
    }
    out.push('}');
    out
}

fn config_map_to_json(env: &Env, obj: &Object<'_>) -> Result<String> {
    let mut entries = BTreeMap::new();
    for key in own_enumerable_keys(env, obj)? {
        let value = get_own_property(env, obj, &key)?;
        if value.get_type()? != ValueType::String {
            return Err(Error::new(
                Status::InvalidArg,
                "a map config value must map string keys to string values",
            ));
        }
        // SAFETY: `get_type()` verified `value` is a JS string.
        entries.insert(key, unsafe { value.cast::<String>()? });
    }
    Ok(encode_json_string_map(&entries))
}

fn config_scalar_to_string(env: &Env, value: Unknown<'_>) -> Result<String> {
    match value.get_type()? {
        // SAFETY: `get_type()` verified the JS value type for each branch.
        ValueType::String => unsafe { value.cast::<String>() },
        ValueType::Boolean => {
            let b = unsafe { value.cast::<bool>()? };
            Ok(if b { "true" } else { "false" }.to_string())
        }
        ValueType::Number => format_number(unsafe { value.cast::<f64>()? })
            .map_err(|msg| Error::new(Status::InvalidArg, msg)),
        ValueType::Object if is_plain_object(env, value)? => Err(Error::new(
            Status::InvalidArg,
            "an object config value is accepted only for a service's map-valued options, such as S3Config.assumeRoleSessionTags",
        )),
        _ => Err(Error::new(
            Status::InvalidArg,
            "unsupported config value type; pass a string, boolean, finite number, or flat array of those",
        )),
    }
}

fn config_field_to_string(env: &Env, value: Unknown<'_>, kind: FieldKind) -> Result<String> {
    match kind {
        FieldKind::Map => match value.get_type()? {
            // SAFETY: `get_type()` verified `value` is a JS string.
            ValueType::String => unsafe { value.cast::<String>() },
            ValueType::Object if is_plain_object(env, value)? => {
                // SAFETY: `is_plain_object` verified `value` is a JS object.
                let obj = unsafe { value.cast::<Object<'_>>()? };
                config_map_to_json(env, &obj)
            }
            _ => Err(Error::new(
                Status::InvalidArg,
                "a map config value must be a plain object mapping strings to strings, or a JSON string",
            )),
        },
        FieldKind::Duration => match value.get_type()? {
            // SAFETY: `get_type()` verified `value` is a JS number.
            ValueType::Number => format_duration_ms(unsafe { value.cast::<f64>()? })
                .map_err(|msg| Error::new(Status::InvalidArg, msg)),
            _ => Err(Error::new(
                Status::InvalidArg,
                "a duration config value must be a finite number of milliseconds",
            )),
        },
        FieldKind::Scalar => {
            if is_array(env, value)? {
                // SAFETY: `is_array` verified `value` is a JS Array.
                let array = unsafe { value.cast::<Array<'_>>()? };
                let mut parts = Vec::with_capacity(array.len() as usize);
                for i in 0..array.len() {
                    let elem = get_array_element(env, value, i)?;
                    if is_array(env, elem)? {
                        return Err(Error::new(
                            Status::InvalidArg,
                            "nested arrays are not supported in config values",
                        ));
                    }
                    parts.push(config_scalar_to_string(env, elem)?);
                }
                return Ok(parts.join(","));
            }
            config_scalar_to_string(env, value)
        }
    }
}

/// Lower a typed `ServiceConfig` and optional `{ context, layers }` object into
/// the normalized scheme and flat string option map consumed by OpenDAL's registry.
pub(crate) fn extract_typed_config(
    env: &Env,
    config: Unknown<'_>,
    options: Option<Unknown<'_>>,
) -> Result<(String, HashMap<String, String>)> {
    let config_obj = cast_plain_object(
        env,
        config,
        "fromConfig expects a ServiceConfig plain object with a 'scheme' property",
    )?;
    let config_keys = own_enumerable_keys(env, &config_obj)?;
    let raw_scheme =
        extract_required_string_key(env, &config_obj, &config_keys, "scheme", "config")?;
    let scheme = parse_scheme(&raw_scheme).map_err(|msg| Error::new(Status::InvalidArg, msg))?;

    let map_fields = map_config_fields(&scheme);
    let duration_fields = duration_config_fields(&scheme);
    let mut map = HashMap::with_capacity(config_keys.len());
    let mut seen_service_keys = HashSet::with_capacity(config_keys.len());

    for raw_key in config_keys {
        if raw_key == "scheme" {
            continue;
        }
        let val = get_own_property(env, &config_obj, &raw_key)?;
        if val.get_type()? == ValueType::Undefined {
            continue;
        }
        let core_key = normalize_field_key(&raw_key);
        let kind = field_kind(&core_key, map_fields, duration_fields);
        let lowered = config_field_to_string(env, val, kind)?;
        insert_unique(
            &mut map,
            &mut seen_service_keys,
            core_key.clone(),
            &core_key,
            lowered,
        )?;
    }

    if let Some(opts_val) = options
        && !matches!(opts_val.get_type()?, ValueType::Undefined | ValueType::Null)
    {
        let opts_obj = cast_plain_object(
            env,
            opts_val,
            "fromConfig options must be a plain object with optional 'context' and 'layers' properties",
        )?;
        let mut context_val = None;
        let mut layers_val = None;

        for key in own_enumerable_keys(env, &opts_obj)? {
            let val = get_own_property(env, &opts_obj, &key)?;
            match key.as_str() {
                "context" => {
                    if val.get_type()? != ValueType::Undefined {
                        context_val = Some(val);
                    }
                }
                "layers" => {
                    if val.get_type()? != ValueType::Undefined {
                        layers_val = Some(val);
                    }
                }
                other => {
                    return Err(Error::new(
                        Status::InvalidArg,
                        format!(
                            "unknown option '{other}' in fromConfig options; expected 'context' or 'layers'"
                        ),
                    ));
                }
            }
        }

        if let Some(ctx_val) = context_val {
            extract_context_options(env, ctx_val, &mut map)?;
        }
        if let Some(layers_val) = layers_val {
            extract_layer_options(env, layers_val, &mut map)?;
        }
    }

    Ok((scheme, map))
}

fn extract_context_options(
    env: &Env,
    ctx_val: Unknown<'_>,
    map: &mut HashMap<String, String>,
) -> Result<()> {
    let ctx_obj = cast_plain_object(env, ctx_val, "options.context must be a plain object")?;
    let mut seen_contexts = HashSet::new();
    for ctx_name in own_enumerable_keys(env, &ctx_obj)? {
        let provider_val = get_own_property(env, &ctx_obj, &ctx_name)?;
        if provider_val.get_type()? == ValueType::Undefined {
            continue;
        }
        let norm_ctx = ctx_name.trim_ascii().to_ascii_lowercase();
        if norm_ctx.is_empty() {
            return Err(Error::new(
                Status::InvalidArg,
                "context provider name must not be empty",
            ));
        }
        if !seen_contexts.insert(norm_ctx.clone()) {
            return Err(Error::new(
                Status::InvalidArg,
                format!("duplicate context provider '{norm_ctx}'"),
            ));
        }
        let provider_obj = cast_plain_object(
            env,
            provider_val,
            &format!("options.context.{ctx_name} must be a plain object"),
        )?;
        let duration_fields = context_duration_fields(&norm_ctx);
        let mut seen_ctx_keys = HashSet::new();
        for raw_key in own_enumerable_keys(env, &provider_obj)? {
            let val = get_own_property(env, &provider_obj, &raw_key)?;
            if val.get_type()? == ValueType::Undefined {
                continue;
            }
            let core_key = normalize_field_key(&raw_key);
            let kind = field_kind(&core_key, &[], duration_fields);
            let lowered = config_field_to_string(env, val, kind)?;
            insert_unique(
                map,
                &mut seen_ctx_keys,
                format!("context.{norm_ctx}.{core_key}"),
                &core_key,
                lowered,
            )?;
        }
    }
    Ok(())
}

fn extract_layer_options(
    env: &Env,
    layers_val: Unknown<'_>,
    map: &mut HashMap<String, String>,
) -> Result<()> {
    if !is_array(env, layers_val)? {
        return Err(Error::new(
            Status::InvalidArg,
            "options.layers must be an array of layer config objects",
        ));
    }
    // SAFETY: `is_array` verified `layers_val` is a JS Array.
    let layers_array = unsafe { layers_val.cast::<Array<'_>>()? };
    let mut layer_names = Vec::with_capacity(layers_array.len() as usize);

    for i in 0..layers_array.len() {
        let layer_val = get_array_element(env, layers_val, i)?;
        let layer_obj = cast_plain_object(
            env,
            layer_val,
            &format!("options.layers[{i}] must be a plain object with a 'name' property"),
        )?;
        let layer_keys = own_enumerable_keys(env, &layer_obj)?;
        let raw_name =
            extract_required_string_key(env, &layer_obj, &layer_keys, "name", "layer config")?;
        let trimmed = raw_name.trim_ascii();
        if trimmed.is_empty() || trimmed.contains(',') {
            return Err(Error::new(
                Status::InvalidArg,
                "expected one non-empty layer name per layer config",
            ));
        }
        let norm_layer = trimmed.to_ascii_lowercase();
        let duration_fields = layer_duration_fields(&norm_layer);
        let mut seen_layer_keys = HashSet::new();

        for raw_key in layer_keys {
            if raw_key == "name" {
                continue;
            }
            let val = get_own_property(env, &layer_obj, &raw_key)?;
            if val.get_type()? == ValueType::Undefined {
                continue;
            }
            let core_key = normalize_field_key(&raw_key);
            let kind = field_kind(&core_key, &[], duration_fields);
            let lowered = config_field_to_string(env, val, kind)?;
            insert_unique(
                map,
                &mut seen_layer_keys,
                format!("layer.{norm_layer}.{core_key}"),
                &core_key,
                lowered,
            )?;
        }

        layer_names.push(norm_layer);
    }

    if !layer_names.is_empty() {
        map.insert("layers".to_string(), layer_names.join(","));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_scheme() {
        assert_eq!(parse_scheme("S3").unwrap(), "s3");
        assert_eq!(parse_scheme("  mini_moka ").unwrap(), "mini-moka");
        assert_eq!(parse_scheme("aliyun-drive").unwrap(), "aliyun-drive");
        assert!(parse_scheme("   ").is_err());
        assert!(parse_scheme("http://127.0.0.1:8080/A_B/").is_err());
        assert!(parse_scheme("memory://localhost/").is_err());
        assert!(parse_scheme("s3://bucket/path?region=us-east-1").is_err());
        assert!(parse_scheme("http:example.com").is_err());
        assert!(parse_scheme("fs/root").is_err());
    }

    #[test]
    fn test_normalize_field_key() {
        assert_eq!(normalize_field_key("connectTimeout"), "connect_timeout");
        assert_eq!(normalize_field_key("connect_timeout"), "connect_timeout");
        assert_eq!(normalize_field_key("CONNECT_TIMEOUT"), "connect_timeout");
        assert_eq!(normalize_field_key("BUCKET"), "bucket");
        assert_eq!(
            normalize_field_key("serverSideEncryptionCustomerKeyMd5"),
            "server_side_encryption_customer_key_md5"
        );
        assert_eq!(
            field_kind("connect_timeout", &[], context_duration_fields("http")),
            FieldKind::Duration
        );
        assert_eq!(
            field_kind("min_delay", &[], layer_duration_fields("retry")),
            FieldKind::Duration
        );
    }

    #[test]
    fn test_format_number() {
        assert_eq!(format_number(0.0).unwrap(), "0");
        assert_eq!(format_number(-0.0).unwrap(), "0");
        assert_eq!(format_number(42.0).unwrap(), "42");
        assert_eq!(format_number(1.5).unwrap(), "1.5");
        assert!(format_number(f64::NAN).is_err());
        assert!(format_number(f64::INFINITY).is_err());
        assert!(format_number(f64::NEG_INFINITY).is_err());
    }

    #[test]
    fn test_format_duration_ms() {
        assert_eq!(format_duration_ms(0.0).unwrap(), "0ms");
        assert_eq!(format_duration_ms(-0.0).unwrap(), "0ms");
        assert_eq!(format_duration_ms(500.0).unwrap(), "500ms");
        assert_eq!(format_duration_ms(-1.0).unwrap(), "-1ms");
        assert_eq!(format_duration_ms(0.5).unwrap(), "500us");
        assert_eq!(format_duration_ms(0.0005).unwrap(), "500ns");
        assert!(format_duration_ms(f64::NAN).is_err());
        assert!(format_duration_ms(f64::INFINITY).is_err());
        assert!(format_duration_ms(1e20).is_err());
    }

    #[test]
    fn test_encode_json_string_map() {
        let empty = BTreeMap::new();
        assert_eq!(encode_json_string_map(&empty), "{}");

        let mut map = BTreeMap::new();
        map.insert(
            "z".to_string(),
            "quote\"slash\\nl\nctrl\u{0001}".to_string(),
        );
        map.insert("a".to_string(), "café".to_string());
        assert_eq!(
            encode_json_string_map(&map),
            "{\"a\":\"café\",\"z\":\"quote\\\"slash\\\\nl\\nctrl\\u0001\"}"
        );
    }
}
