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

#![cfg(not(target_arch = "wasm32"))]

use opendal::{ErrorKind, Operator, Result};

#[cfg(feature = "services-http")]
#[path = "operator_config/http.rs"]
mod http;

#[test]
#[deny(deprecated)]
fn operator_factory_aliases_match_the_explicit_signature() -> Result<()> {
    use opendal::OperatorUri;

    let factory: fn(&OperatorUri) -> Result<Operator> = |uri| Operator::from_uri(uri);
    #[expect(deprecated)]
    let facade_factory: opendal::OperatorFactory = factory;
    #[expect(deprecated)]
    let core_factory: opendal_core::OperatorFactory = facade_factory;

    let uri = OperatorUri::new("memory", [])?;
    assert_eq!(core_factory(&uri)?.info().scheme(), "memory");
    Ok(())
}

#[test]
fn enabled_layers_are_registered_by_the_facade() -> Result<()> {
    #[cfg(not(feature = "auto-register-services"))]
    opendal::init_default_registry();
    for (name, enabled, options) in [
        ("aimd", cfg!(feature = "layers-aimd"), ""),
        (
            "chaos",
            cfg!(feature = "layers-chaos"),
            "&layer.chaos.error_ratio=0",
        ),
        ("checksum", cfg!(feature = "layers-checksum"), ""),
        (
            "concurrent_limit",
            cfg!(feature = "layers-concurrent-limit"),
            "&layer.concurrent_limit.permits=1",
        ),
        ("hedge", cfg!(feature = "layers-hedge"), ""),
        ("logging", cfg!(feature = "layers-logging"), ""),
        ("mime_guess", cfg!(feature = "layers-mime-guess"), ""),
        ("retry", cfg!(feature = "layers-retry"), ""),
        ("sanity_check", cfg!(feature = "layers-sanity-check"), ""),
        ("tail_cut", cfg!(feature = "layers-tail-cut"), ""),
        (
            "throttle",
            cfg!(feature = "layers-throttle"),
            "&layer.throttle.bandwidth=1&layer.throttle.burst=1",
        ),
        ("timeout", cfg!(feature = "layers-timeout"), ""),
        ("tracing", cfg!(feature = "layers-tracing"), ""),
    ] {
        let result = Operator::from_uri(format!("memory:///?layers={name}{options}"));
        if enabled {
            result?;
        } else {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::Unsupported, "{name}");
        }
    }
    Ok(())
}

#[test]
fn rejects_invalid_config_and_unregistered_components() {
    opendal::init_default_registry();
    for (query, kind) in [
        ("layers=retry,retry", ErrorKind::ConfigInvalid),
        ("layers=retry,", ErrorKind::ConfigInvalid),
        ("layers=nonexistent", ErrorKind::Unsupported),
        ("context.unknown.key=1", ErrorKind::Unsupported),
        #[cfg(feature = "layers-throttle")]
        (
            "layers=throttle&layer.throttle.bandwidth=0&layer.throttle.burst=1",
            ErrorKind::ConfigInvalid,
        ),
        #[cfg(feature = "layers-chaos")]
        (
            "layers=chaos&layer.chaos.error_ratio=1.5",
            ErrorKind::ConfigInvalid,
        ),
    ] {
        let error = Operator::from_uri(format!("memory:///?{query}")).unwrap_err();
        assert_eq!(error.kind(), kind, "{query}: {error}");
    }
}

#[tokio::test]
async fn configured_capability_override_applies_to_uri_and_map_callers() -> Result<()> {
    #[cfg(not(feature = "auto-register-services"))]
    opendal::init_default_registry();

    let uri = Operator::from_uri(concat!(
        "memory:///?layers=capability_override",
        "&layer.capability_override.overrides=write_with_if_not_exists%3Dfalse",
        "%2Cfile_and_dir_coexist%3Dfalse%2Cdelete_max_size%3D7",
    ))?;
    let map = Operator::via_iter(
        "memory",
        [
            ("layers", "capability_override"),
            (
                "layer.capability_override.overrides",
                "write_with_if_not_exists=false,file_and_dir_coexist=false,delete_max_size=7",
            ),
            ("layer.capability_override.future_option", "ignored"),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned())),
    )?;
    for op in [uri, map] {
        let info = op.info();
        assert!(!info.capability().write_with_if_not_exists());
        assert_eq!(info.capability().delete_max_size(), Some(7));
        assert!(!info.hints().file_and_dir_coexist());

        op.write("file", "body").await?;
        let error = op
            .write_with("other", "body")
            .if_not_exists(true)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
    Ok(())
}

#[test]
fn configured_capability_override_rejects_invalid_assignments() {
    #[cfg(not(feature = "auto-register-services"))]
    opendal::init_default_registry();

    const OPTION: &str = "layer.capability_override.overrides";
    for overrides in [
        None,
        Some(""),
        Some(",,"),
        Some("read"),
        Some("read_with_override_cache_control=true"),
        Some("shared=invalid-probe-value"),
        Some("delete_max_size=-1"),
        Some("presign=true"),
    ] {
        let mut uri = "memory:///?layers=capability_override".to_owned();
        let mut options = vec![("layers".to_owned(), "capability_override".to_owned())];
        if let Some(value) = overrides {
            uri.push_str(&format!("&{OPTION}={value}"));
            options.push((OPTION.to_owned(), value.to_owned()));
        }
        for result in [
            Operator::from_uri(uri),
            Operator::via_iter("memory", options),
        ] {
            let error = result.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{overrides:?}");
            for diagnostic in [error.to_string(), format!("{error:#?}")] {
                assert!(diagnostic.contains(OPTION), "{diagnostic}");
                assert!(!diagnostic.contains("invalid-probe-value"), "{diagnostic}");
            }
        }
    }
}

#[cfg(any(
    feature = "layers-aimd",
    feature = "layers-checksum",
    feature = "layers-hedge",
    feature = "layers-tail-cut",
))]
#[test]
fn configured_layers_reject_invalid_options() {
    opendal::init_default_registry();
    for (layer, field, value) in [
        #[cfg(feature = "layers-aimd")]
        ("aimd", "min_rate", "NaN"),
        #[cfg(feature = "layers-aimd")]
        ("aimd", "max_rate", "0.5"),
        #[cfg(feature = "layers-aimd")]
        ("aimd", "decrease_factor", "1"),
        #[cfg(feature = "layers-aimd")]
        ("aimd", "window", "PT0S"),
        #[cfg(feature = "layers-aimd")]
        ("aimd", "burst", "0"),
        #[cfg(feature = "layers-checksum")]
        ("checksum", "write", "crc32"),
        #[cfg(feature = "layers-checksum")]
        ("checksum", "require_write", ""),
        #[cfg(feature = "layers-hedge")]
        ("hedge", "read_delay", "-1ms"),
        #[cfg(feature = "layers-hedge")]
        ("hedge", "max_hedges", "-1"),
        #[cfg(feature = "layers-hedge")]
        ("hedge", "hedge_read", "yes"),
        #[cfg(feature = "layers-tail-cut")]
        ("tail_cut", "percentile", "49"),
        #[cfg(feature = "layers-tail-cut")]
        ("tail_cut", "safety_factor", "NaN"),
        #[cfg(feature = "layers-tail-cut")]
        ("tail_cut", "window", "PT121S"),
        #[cfg(feature = "layers-tail-cut")]
        ("tail_cut", "max_deadline", "499ms"),
        #[cfg(feature = "layers-tail-cut")]
        ("tail_cut", "min_deadline", "31s"),
    ] {
        let key = format!("layer.{layer}.{field}");
        let uri = format!("memory:///?layers={layer}&{key}={value}");
        let error = Operator::from_uri(uri.as_str()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{uri}: {error}");
        assert!(error.to_string().contains(field), "{uri}: {error}");

        let options = [
            ("layers".to_owned(), layer.to_owned()),
            (key, value.to_owned()),
        ];
        let error = Operator::via_iter("memory", options).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{uri}: {error}");
        assert!(error.to_string().contains(field), "{uri}: {error}");
    }
}

#[cfg(feature = "layers-checksum")]
#[tokio::test]
async fn configured_checksum_requirements_apply_to_memory_io() -> Result<()> {
    opendal::init_default_registry();
    let uri = "memory:///?layers=checksum&layer.checksum.write=sha1&layer.checksum.require_write=ON&layer.checksum.require_read=true";
    let strict = Operator::from_uri(uri)?;
    let error = strict.write("file", "body").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(!strict.exists("file").await?);

    let read_required = Operator::from_uri((uri, [("LAYER.CHECKSUM.WRITE", "none")]))?;
    read_required.write("file", "body").await?;
    let error = read_required.read("file").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);

    let disabled = Operator::via_iter(
        "memory",
        std::collections::HashMap::from([
            ("layers".to_owned(), "checksum".to_owned()),
            ("layer.checksum.write".to_owned(), "none".to_owned()),
            ("layer.checksum.require_write".to_owned(), "true".to_owned()),
            ("layer.checksum.require_read".to_owned(), "true".to_owned()),
            ("layer.checksum.verify_read".to_owned(), "OFF".to_owned()),
        ]),
    )?;
    disabled.write("file", "body").await?;
    assert_eq!(disabled.read("file").await?.to_bytes(), "body");
    Ok(())
}

#[cfg(feature = "layers-tail-cut")]
#[tokio::test]
async fn configured_tail_cut_uses_the_deadline_after_one_sample() -> Result<()> {
    use std::future::pending;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use opendal::raw::BoxedStaticFuture;
    use opendal::{Execute, Executor};

    struct Deadlines(Arc<Mutex<Vec<Duration>>>);

    impl Execute for Deadlines {
        fn execute(&self, future: BoxedStaticFuture<()>) {
            tokio::spawn(future);
        }

        fn sleep(&self, duration: Duration) -> Option<BoxedStaticFuture<()>> {
            self.0.lock().unwrap().push(duration);
            Some(Box::pin(pending()))
        }
    }

    opendal::init_default_registry();
    let op = Operator::via_iter(
        "memory",
        [
            ("layers", "tail_cut"),
            ("layer.tail_cut.min_samples", "1"),
            ("layer.tail_cut.min_deadline", "7ms"),
            ("layer.tail_cut.max_deadline", "PT0.007S"),
        ]
        .map(|(key, value)| (key.to_owned(), value.to_owned())),
    )?;
    let deadlines = Arc::new(Mutex::new(Vec::new()));
    let ctx = op
        .base_context()
        .with_executor(Executor::with(Deadlines(deadlines.clone())));
    let op = op.with_context(ctx);
    op.write("file", "body").await?;
    op.stat("file").await?;
    assert!(deadlines.lock().unwrap().is_empty());

    op.stat("file").await?;
    assert_eq!(*deadlines.lock().unwrap(), [Duration::from_millis(7)]);
    Ok(())
}

#[cfg(all(
    feature = "services-s3",
    feature = "layers-logging",
    any(
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls"
    ),
))]
#[test]
fn s3_uri_components_take_precedence_with_http_options_and_layers() -> Result<()> {
    #[cfg(not(feature = "auto-register-services"))]
    opendal::install_default();
    let op = Operator::from_uri((
        "s3://uri-bucket/uri-root?bucket=ignored-bucket&root=ignored-root",
        [
            ("region", "us-east-1"),
            ("disable_config_load", "true"),
            ("allow_anonymous", "true"),
            ("layers", "logging"),
            ("context.http.proxy", "http://127.0.0.1:9"),
        ],
    ))?;
    assert_eq!(op.info().name(), "uri-bucket");
    assert_eq!(op.info().root(), "/uri-root/");
    Ok(())
}

#[cfg(feature = "services-baidu-netdisk")]
#[test]
fn baidu_netdisk_uri_requires_empty_authority() -> Result<()> {
    opendal::init_default_registry();

    let root = "/apps/MyApp/data";
    let token = ("access_token", "test-token");
    let options = [token, ("root", root)];
    let from_path = Operator::from_uri(("baidu-netdisk:///apps/MyApp/data", [token]))?;
    assert_eq!(from_path.info().root(), "/apps/MyApp/data/");
    let from_options = Operator::from_uri(("baidu-netdisk", options))?;
    assert_eq!(from_options.info().root(), "/apps/MyApp/data/");

    for uri in [
        "baidu-netdisk://ignored/apps/MyApp/data",
        "baidu-netdisk://localhost:8080/apps/MyApp/data",
        "baidu-netdisk://ignored",
    ] {
        let err = Operator::from_uri((uri, options)).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid, "{uri}: {err}");
        assert!(err.message().contains("authority"), "{uri}: {err}");
    }
    Ok(())
}

#[cfg(any(
    feature = "http-transport-reqwest-native-tls",
    feature = "http-transport-reqwest-rustls"
))]
#[test]
fn proxy_config_diagnostics_do_not_expose_values() -> Result<()> {
    use opendal::OperatorUri;

    #[cfg(not(feature = "auto-register-services"))]
    opendal::install_default();
    let dummy = "dummy-proxy-marker";
    let url = format!("http://dummy-user:{dummy}@127.0.0.1:9");
    let uri = OperatorUri::new("memory", [("context.http.proxy".to_owned(), url)])?;
    assert!(!format!("{uri:?}").contains(dummy));
    Operator::from_uri(uri)?;

    let invalid_url = format!("http://dummy-user:{dummy}@[broken-ipv6");
    let error =
        Operator::via_iter("memory", [("context.http.proxy".to_owned(), invalid_url)]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
    for diagnostic in [
        error.to_string(),
        format!("{error:?}"),
        format!("{error:#?}"),
    ] {
        assert!(!diagnostic.contains(dummy), "{diagnostic}");
    }
    Ok(())
}
