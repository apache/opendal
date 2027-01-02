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

use std::time::Duration;

use http::{Method, Request, Response, StatusCode, Uri};
use opendal_core::Configurator;
use opendal_core::ErrorKind;
use opendal_core::IntoOperatorUri;
use opendal_core::Operator;
use opendal_core::OperatorRegistry;
use opendal_core::{Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext, Result};

use super::*;

type Options<'a> = &'a [(&'a str, &'a str)];

fn registry() -> &'static OperatorRegistry {
    let registry = OperatorRegistry::get();
    for register in [
        register_s3_service as fn(&OperatorRegistry),
        register_oci_service,
        register_r2_service,
        register_supabase_service,
    ] {
        register(registry);
    }
    registry
}

async fn presign(uri: &str, options: &[(&str, &str)]) -> (Uri, String) {
    let credentials = [
        ("access_key_id", "test-access"),
        ("secret_access_key", "test-secret"),
    ];
    registry();
    let op = Operator::from_uri((uri, options.iter().copied().chain(credentials)))
        .unwrap_or_else(|error| panic!("{uri}: {error}"));
    let provider_uri = uri.parse::<Uri>().unwrap();
    assert_eq!(op.info().scheme(), provider_uri.scheme_str().unwrap());
    assert_eq!(op.info().root(), format!("{}/", provider_uri.path()));

    presign_read(&op).await
}

async fn presign_read(op: &Operator) -> (Uri, String) {
    let request = op
        .presign_read("file", Duration::from_secs(60))
        .await
        .unwrap();
    let url = request.uri().clone();
    let credential = crate::tests::signed_query_value(&url, "X-Amz-Credential");
    let scope: Vec<_> = credential.split('/').collect();
    assert_eq!(scope[0], "test-access");
    assert_eq!(scope[3], "s3");
    (url, scope[2].to_owned())
}

#[tokio::test]
async fn signing_requires_ascii_hosts_and_preserves_routed_paths() {
    let endpoint = "https://例子.example:9443/base";
    let encoded = "https://%E4%BE%8B%E5%AD%90.example:9443/base";
    let mixed = "https://%E4%BE%8B%E5%AD%90%2E%65xample:9443/base";
    let minio = |endpoint| {
        S3::default()
            .provider("minio")
            .bucket("bucket")
            .endpoint(endpoint)
            .access_key_id("test-access")
            .secret_access_key("test-secret")
    };
    let s3 = |endpoint| {
        S3::default()
            .bucket("bucket")
            .region("us-west-2")
            .endpoint(endpoint)
            .access_key_id("test-access")
            .secret_access_key("test-secret")
    };
    for op in [
        Operator::new(minio(endpoint)),
        Operator::new(minio(encoded)),
        Operator::new(minio(mixed)),
        Operator::new(s3(mixed)),
        Operator::new(s3(encoded)),
        Operator::new(s3(endpoint)),
        Operator::new(s3("例子.example:9443/base")),
    ] {
        assert_eq!(op.unwrap_err().kind(), ErrorKind::ConfigInvalid);
    }
    let ascii = "https://xn--fsqu00a.example:9443/base";
    for op in [
        Operator::new(minio(ascii)),
        Operator::new(s3(ascii)),
        Operator::new(s3("xn--fsqu00a.example:9443/base")),
    ] {
        let request = op
            .unwrap()
            .presign_read("file", Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(request.uri().scheme_str(), Some("https"));
        assert_eq!(request.uri().host(), Some("xn--fsqu00a.example"));
        assert_eq!(request.uri().port_u16(), Some(9443));
        assert_eq!(request.uri().path(), "/base/bucket/file");
    }

    let route = "proxy.example:9443/route/https://origin.example";
    let virtual_op = Operator::new(s3(route).enable_virtual_host_style()).unwrap();
    let signed = virtual_op
        .presign_read("file", Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(
        signed.uri().authority().unwrap(),
        "bucket.proxy.example:9443"
    );
    assert_eq!(signed.uri().path(), "/route/https://origin.example/file");

    let op = Operator::new(s3(route)).unwrap();
    let request = op
        .presign_read("file", Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(request.uri().scheme_str(), Some("https"));
    assert_eq!(request.uri().authority().unwrap(), "proxy.example:9443");
    assert_eq!(
        request.uri().path(),
        "/route/https://origin.example/bucket/file"
    );
    assert_eq!(
        Operator::new(minio(route)).unwrap_err().kind(),
        ErrorKind::ConfigInvalid
    );
}

#[tokio::test]
async fn minio_builder_presigns_with_selected_addressing() {
    for (virtual_host_style, host, path) in [
        (None, "minio.internal", "/proxy/minio/root/file"),
        (Some(true), "minio.minio.internal", "/proxy/root/file"),
        (Some(false), "minio.internal", "/proxy/minio/root/file"),
    ] {
        let builder = S3::default()
            .provider("minio")
            .bucket("minio")
            .root("root")
            .endpoint("http://minio.internal:9000/proxy/")
            .access_key_id("test-access")
            .secret_access_key("test-secret")
            .disable_config_load();
        let (builder, expected_region) = match virtual_host_style {
            None => (builder, "auto"),
            Some(value) => (
                builder.virtual_host_style(value).region("minio-local"),
                "minio-local",
            ),
        };
        let (url, region) = presign_read(&Operator::new(builder).unwrap()).await;
        assert_eq!(url.scheme_str(), Some("http"), "{virtual_host_style:?}");
        assert_eq!(url.host(), Some(host), "{virtual_host_style:?}");
        assert_eq!(url.port_u16(), Some(9000), "{virtual_host_style:?}");
        assert_eq!(url.path(), path, "{virtual_host_style:?}");
        assert_eq!(region, expected_region, "{virtual_host_style:?}");
    }
}

#[tokio::test]
async fn r2_endpoints_use_path_style_and_sign_in_auto_region() {
    let cases: &[(Options<'_>, &str)] = &[
        (
            &[("account_id", "account")],
            "https://account.r2.cloudflarestorage.com/account/root/file",
        ),
        (
            &[("account_id", "account"), ("jurisdiction", "eu")],
            "https://account.eu.r2.cloudflarestorage.com/account/root/file",
        ),
        (
            &[("account_id", "account"), ("jurisdiction", "fedramp")],
            "https://account.fedramp.r2.cloudflarestorage.com/account/root/file",
        ),
        (
            &[("account_id", "account"), ("jurisdiction", "us")],
            "https://account.us.r2.cloudflarestorage.com/account/root/file",
        ),
        (
            &[("endpoint", "http://account.example.test:9000/proxy/")],
            "http://account.example.test:9000/proxy/account/root/file",
        ),
    ];
    for &(options, expected) in cases {
        let (url, region) = presign("r2://account/root", options).await;
        assert_eq!(
            url.to_string().split_once('?').unwrap().0,
            expected,
            "{options:?}"
        );
        assert_eq!(region, "auto", "{options:?}");
    }
}

#[tokio::test]
async fn provider_uris_use_documented_endpoints_and_signing_regions() {
    let cases: &[(&str, Options<'_>, &str, &str, &str)] = &[
        (
            "s3://bucket/root?provider=custom&region=us-east-1&enable_virtual_host_style=true",
            &[("endpoint", "https://us-sea-9.linodeobjects.com")],
            "bucket.us-sea-9.linodeobjects.com",
            "/root/file",
            "us-east-1",
        ),
        (
            "s3://bucket/root?provider=ceph-rgw",
            &[("endpoint", "https://rgw.example.com/stores/")],
            "rgw.example.com",
            "/stores/bucket/root/file",
            "us-east-1",
        ),
        (
            "s3://bucket/root?provider=garage",
            &[
                ("endpoint", "http://localhost:3900"),
                ("region", "my-garage"),
            ],
            "localhost",
            "/bucket/root/file",
            "my-garage",
        ),
        (
            "s3://bucket/root?provider=custom&region=us-standard",
            &[(
                "endpoint",
                "https://s3.private.us.cloud-object-storage.appdomain.cloud",
            )],
            "s3.private.us.cloud-object-storage.appdomain.cloud",
            "/bucket/root/file",
            "us-standard",
        ),
        (
            "s3://bucket/root?provider=custom&region=us-east-1",
            &[("endpoint", "https://e2.example.com")],
            "e2.example.com",
            "/bucket/root/file",
            "us-east-1",
        ),
        (
            "s3://bucket/root?provider=ionos",
            &[("region", "de")],
            "s3.eu-central-1.ionoscloud.com",
            "/bucket/root/file",
            "de",
        ),
        (
            "s3://bucket/root?provider=custom&region=us-east-2",
            &[(
                "endpoint",
                "https://br-example.storage.c-6.us-east-2.aws.neon.tech/",
            )],
            "br-example.storage.c-6.us-east-2.aws.neon.tech",
            "/bucket/root/file",
            "us-east-2",
        ),
        (
            "r2://bucket/root?account_id=example-account&jurisdiction=us&disable_config_load=true",
            &[],
            "example-account.us.r2.cloudflarestorage.com",
            "/bucket/root/file",
            "auto",
        ),
        (
            "s3://bucket/root?provider=rustfs",
            &[("endpoint", "http://localhost:9000")],
            "localhost",
            "/bucket/root/file",
            "us-east-1",
        ),
        (
            "s3://bucket/root?provider=seaweedfs",
            &[("endpoint", "http://localhost:8333")],
            "localhost",
            "/bucket/root/file",
            "us-east-1",
        ),
        (
            "s3://bucket/root?provider=custom&region=us-east-1",
            &[("endpoint", "https://gateway.storjshare.io")],
            "gateway.storjshare.io",
            "/bucket/root/file",
            "us-east-1",
        ),
        (
            "s3://bucket/root?provider=exoscale",
            &[("region", "ch-dk-2")],
            "sos-ch-dk-2.exo.io",
            "/bucket/root/file",
            "ch-dk-2",
        ),
        (
            "s3://bucket/root?provider=hetzner",
            &[("region", "fsn1")],
            "bucket.fsn1.your-objectstorage.com",
            "/root/file",
            "fsn1",
        ),
        (
            "oci://namespace/root",
            &[("namespace", "namespace"), ("region", "us-ashburn-1")],
            "namespace.compat.objectstorage.us-ashburn-1.oci.customer-oci.com",
            "/namespace/root/file",
            "us-ashburn-1",
        ),
        (
            "s3://bucket/root?provider=ovhcloud",
            &[("region", "gra")],
            "bucket.s3.gra.io.cloud.ovh.net",
            "/root/file",
            "gra",
        ),
        (
            "s3://bucket/root?provider=qingstor",
            &[("region", "pek3a")],
            "s3.pek3a.qsstor.com",
            "/bucket/root/file",
            "pek3a",
        ),
        (
            "s3://bucket/root?provider=scaleway",
            &[("region", "nl-ams")],
            "s3.nl-ams.scw.cloud",
            "/bucket/root/file",
            "nl-ams",
        ),
        (
            "s3://lon1/root?provider=spaces",
            &[("region", "lon1")],
            concat!("lon1", ".lon1.digitaloceanspaces.com"),
            "/root/file",
            "us-east-1",
        ),
        (
            "supabase://bucket/root",
            &[("project_ref", "example-project"), ("region", "us-west-1")],
            "example-project.storage.supabase.co",
            "/storage/v1/s3/bucket/root/file",
            "us-west-1",
        ),
        (
            "s3://bucket/root?provider=custom&region=auto&endpoint=https%3A%2F%2Ft3.storage.dev&enable_virtual_host_style=true",
            &[],
            "bucket.t3.storage.dev",
            "/root/file",
            "auto",
        ),
        (
            "s3://bucket/root?provider=wasabi",
            &[("region", "eu-west-2")],
            "s3.eu-west-2.wasabisys.com",
            "/bucket/root/file",
            "eu-west-2",
        ),
        (
            "s3://bucket/root?provider=b2",
            &[("region", "us-west-004")],
            "s3.us-west-004.backblazeb2.com",
            "/bucket/root/file",
            "us-west-004",
        ),
        (
            "s3://bucket.example.com/root?provider=custom&region=auto&endpoint=https%3A%2F%2Fstorage.googleapis.com",
            &[],
            "storage.googleapis.com",
            "/bucket.example.com/root/file",
            "auto",
        ),
        (
            "s3://bucket/root?provider=obs&region=cn-north-1",
            &[],
            "bucket.obs.cn-north-1.myhuaweicloud.com",
            "/root/file",
            "cn-north-1",
        ),
        (
            "s3://bucket/root?provider=obs",
            &[("region", "cn-north-4")],
            "bucket.obs.cn-north-4.myhuaweicloud.com",
            "/root/file",
            "cn-north-4",
        ),
        (
            "s3://bucket/root?provider=oss",
            &[("region", "cn-hangzhou")],
            "bucket.s3.oss-cn-hangzhou.aliyuncs.com",
            "/root/file",
            "cn-hangzhou",
        ),
        (
            "s3://bucket-name-1250000000/root?provider=cos",
            &[("region", "ap-guangzhou")],
            "bucket-name-1250000000.cos.ap-guangzhou.myqcloud.com",
            "/root/file",
            "ap-guangzhou",
        ),
        (
            "s3://bucket/root?provider=custom&enable_virtual_host_style=true",
            &[
                ("endpoint", "https://tos-s3-cn-beijing.volces.com"),
                ("region", "cn-beijing"),
            ],
            "bucket.tos-s3-cn-beijing.volces.com",
            "/root/file",
            "cn-beijing",
        ),
        (
            "s3://bucket/root?provider=custom&enable_virtual_host_style=true",
            &[
                ("endpoint", "https://tos-s3-cn-beijing.bytepluses.com.cn"),
                ("region", "cn-beijing"),
            ],
            "bucket.tos-s3-cn-beijing.bytepluses.com.cn",
            "/root/file",
            "cn-beijing",
        ),
        (
            "s3://bucket/root?provider=custom&enable_virtual_host_style=true",
            &[
                ("endpoint", "https://tos-s3-ap-southeast-1.bytepluses.com"),
                ("region", "ap-southeast-1"),
            ],
            "bucket.tos-s3-ap-southeast-1.bytepluses.com",
            "/root/file",
            "ap-southeast-1",
        ),
        (
            "s3://container/root?provider=swift",
            &[("endpoint", "https://swift.example.com")],
            "swift.example.com",
            "/container/root/file",
            "us-east-1",
        ),
        (
            "s3://example-repo/dev/data?provider=custom&region=us-east-1",
            &[("endpoint", "https://lakefs.example.com")],
            "lakefs.example.com",
            "/example-repo/dev/data/file",
            "us-east-1",
        ),
    ];

    for &(uri, options, expected_host, expected_path, expected_region) in cases {
        let (url, region) = presign(uri, options).await;
        assert_eq!(url.host(), Some(expected_host), "{uri}");
        assert_eq!(url.path(), expected_path, "{uri}");
        assert_eq!(region, expected_region, "{uri}");
    }
}

#[tokio::test]
async fn explicit_endpoint_addressing_and_signing_options_take_precedence() {
    let (url, _) = presign(
        "s3://bucket/root?provider=oss&region=cn-hangzhou&enable_virtual_host_style=false",
        &[],
    )
    .await;
    assert_eq!(url.host(), Some("s3.oss-cn-hangzhou.aliyuncs.com"));
    assert_eq!(url.path(), "/bucket/root/file");

    let (url, region) = presign(
        "s3://bucket/root?provider=spaces",
        &[
            ("endpoint", "http://127.0.0.1:9000/proxy/"),
            ("region", "custom-region"),
            ("enable_virtual_host_style", "false"),
        ],
    )
    .await;
    let spaces = Operator::new(
        S3::default()
            .provider("spaces")
            .bucket("bucket")
            .root("root")
            .endpoint("http://127.0.0.1:9000/proxy/")
            .region("custom-region")
            .virtual_host_style(false)
            .access_key_id("test-access")
            .secret_access_key("test-secret"),
    )
    .unwrap();
    for (url, region) in [(url, region), presign_read(&spaces).await] {
        assert_eq!(url.host(), Some("127.0.0.1"));
        assert_eq!(url.port_u16(), Some(9000));
        assert_eq!(url.path(), "/proxy/bucket/root/file");
        assert_eq!(region, "custom-region");
    }

    let (url, region) = presign(
        "s3://bucket/root?provider=wasabi",
        &[
            ("region", "custom-region"),
            ("endpoint", "https://s3.example.test"),
        ],
    )
    .await;
    assert_eq!(url.host(), Some("s3.example.test"));
    assert_eq!(region, "custom-region");

    let (url, region) = presign(
        "s3://bucket/root?provider=obs&region=cn-north-4",
        &[("endpoint", "https://obs.example.test:8443")],
    )
    .await;
    assert_eq!(url.host(), Some("bucket.obs.example.test"));
    assert_eq!(url.port_u16(), Some(8443));
    assert_eq!(url.path(), "/root/file");
    assert_eq!(region, "cn-north-4");
}

#[tokio::test]
async fn deployment_options_override_signing_region_and_addressing() {
    let (url, region) = presign(
        "s3://bucket/root?provider=ceph-rgw",
        &[
            ("endpoint", "https://rgw.example.com:8443"),
            ("region", "my-zonegroup"),
            ("enable_virtual_host_style", "true"),
        ],
    )
    .await;
    assert_eq!(url.host(), Some("bucket.rgw.example.com"));
    assert_eq!(url.port_u16(), Some(8443));
    assert_eq!(url.path(), "/root/file");
    assert_eq!(region, "my-zonegroup");

    let (url, region) = presign(
        "s3://bucket/root?provider=custom",
        &[
            (
                "endpoint",
                "https://s3.eu-de.cloud-object-storage.appdomain.cloud",
            ),
            ("region", "eu-de"),
            ("enable_virtual_host_style", "true"),
        ],
    )
    .await;
    assert_eq!(
        url.host(),
        Some("bucket.s3.eu-de.cloud-object-storage.appdomain.cloud")
    );
    assert_eq!(url.path(), "/root/file");
    assert_eq!(region, "eu-de");

    let (url, region) = presign(
        "s3://bucket/root?provider=custom",
        &[
            ("endpoint", "https://proxy.example.com/neon"),
            ("region", "eu-west-1"),
        ],
    )
    .await;
    assert_eq!(url.host(), Some("proxy.example.com"));
    assert_eq!(url.path(), "/neon/bucket/root/file");
    assert_eq!(region, "eu-west-1");

    let (url, region) = presign(
        "s3://bucket/root?provider=ionos",
        &[
            ("endpoint", "https://s3.example.test"),
            ("region", "custom-region"),
        ],
    )
    .await;
    assert_eq!(url.host(), Some("s3.example.test"));
    assert_eq!(region, "custom-region");

    let (url, region) = presign(
        "s3://bucket/root?provider=ionos",
        &[("region", "eu-central-4")],
    )
    .await;
    assert_eq!(url.host(), Some("s3.eu-central-4.ionoscloud.com"));
    assert_eq!(url.path(), "/bucket/root/file");
    assert_eq!(region, "eu-central-4");

    let (url, region) = presign(
        "s3://bucket/root?provider=oss",
        &[
            (
                "endpoint",
                "https://s3.oss-cn-hangzhou-internal.aliyuncs.com",
            ),
            ("region", "cn-hangzhou"),
        ],
    )
    .await;
    assert_eq!(
        url.host(),
        Some("bucket.s3.oss-cn-hangzhou-internal.aliyuncs.com")
    );
    assert_eq!(url.path(), "/root/file");
    assert_eq!(region, "cn-hangzhou");

    let (url, region) = presign(
        "s3://container/root?provider=swift",
        &[
            ("endpoint", "https://s3.swift.example.com"),
            ("region", "swift-local"),
            ("enable_virtual_host_style", "true"),
        ],
    )
    .await;
    assert_eq!(url.host(), Some("container.s3.swift.example.com"));
    assert_eq!(url.path(), "/root/file");
    assert_eq!(region, "swift-local");

    let (url, region) = presign(
        "s3://team-a--example-repo/dev?provider=custom",
        &[
            ("endpoint", "https://s3.lakefs.example.com"),
            ("region", "lakefs-local"),
            ("enable_virtual_host_style", "true"),
        ],
    )
    .await;
    assert_eq!(
        url.host(),
        Some("team-a--example-repo.s3.lakefs.example.com")
    );
    assert_eq!(url.path(), "/dev/file");
    assert_eq!(region, "lakefs-local");
}

#[tokio::test]
async fn presets_presign_with_the_supplied_session_token() {
    for (uri, options, expected_region) in [
        (
            "supabase://bucket/root",
            &[
                ("endpoint", "http://127.0.0.1:54321/storage/v1/s3"),
                ("region", "local"),
            ][..],
            "local",
        ),
        (
            "s3://bucket/root?provider=custom&region=auto&endpoint=https%3A%2F%2Ft3.storage.dev&enable_virtual_host_style=true",
            &[][..],
            "auto",
        ),
        (
            "r2://bucket/root",
            &[("account_id", "example-account")][..],
            "auto",
        ),
        (
            "s3://bucket/root?provider=minio",
            &[("endpoint", "https://minio.example.test")][..],
            "auto",
        ),
        (
            "s3://bucket/root?provider=wasabi",
            &[("region", "us-east-1")][..],
            "us-east-1",
        ),
        (
            "s3://bucket-1250000000/root?provider=cos",
            &[("region", "ap-guangzhou")][..],
            "ap-guangzhou",
        ),
        (
            "s3://bucket/root?provider=obs",
            &[("region", "cn-north-1")][..],
            "cn-north-1",
        ),
        (
            "s3://bucket/root?provider=oss",
            &[("region", "cn-hangzhou")][..],
            "cn-hangzhou",
        ),
        (
            "s3://example-repo/root?provider=custom&region=us-east-1",
            &[("endpoint", "https://lakefs.example.com")][..],
            "us-east-1",
        ),
    ] {
        let mut options = options.to_vec();
        options.extend([
            ("session_token", "test-token"),
            ("disable_config_load", "true"),
        ]);
        let (url, region) = presign(uri, &options).await;
        assert_eq!(region, expected_region, "{uri}");
        assert_eq!(
            url.into_operator_uri()
                .unwrap()
                .option("x-amz-security-token"),
            Some("test-token"),
            "{uri}"
        );
    }
}

#[tokio::test]
async fn obs_s3_put_uses_sigv4_with_unsigned_payload() -> Result<()> {
    struct CheckObsPut;

    impl HttpTransport for CheckObsPut {
        async fn fetch(&self, request: Request<Buffer>) -> Result<Response<HttpBody>> {
            assert_eq!(request.method(), Method::PUT);
            assert_eq!(
                request.uri(),
                "https://example-bucket.obs.cn-north-1.myhuaweicloud.com/prefix/file"
            );
            assert_eq!(request.body().to_vec(), b"test payload");
            let headers = request.headers();
            assert_eq!(headers["x-amz-content-sha256"], "UNSIGNED-PAYLOAD");
            assert_eq!(headers["x-amz-security-token"], "test-token");
            assert!(
                headers
                    .keys()
                    .all(|name| !name.as_str().starts_with("x-amz-checksum-"))
            );
            assert!(!headers.contains_key("x-amz-sdk-checksum-algorithm"));

            let auth = headers[http::header::AUTHORIZATION].to_str().unwrap();
            let (credential, signature_fields) = auth
                .strip_prefix("AWS4-HMAC-SHA256 Credential=")
                .unwrap()
                .split_once(", SignedHeaders=")
                .unwrap();
            let (access_key, scope) = credential.split_once('/').unwrap();
            assert_eq!(access_key, "test-access");
            let (_, region_service) = scope.split_once('/').unwrap();
            assert_eq!(region_service, "cn-north-1/s3/aws4_request");
            let (signed_headers, _) = signature_fields.split_once(", Signature=").unwrap();
            assert!(
                signed_headers
                    .split(';')
                    .any(|name| name == "x-amz-security-token")
            );

            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(HttpBody::empty())
                .unwrap())
        }
    }

    let op = registry()
        .load((
            "s3://example-bucket/prefix?provider=obs&region=cn-north-1",
            [
                ("access_key_id", "test-access"),
                ("secret_access_key", "test-secret"),
                ("session_token", "test-token"),
            ],
        ))?
        .with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(CheckObsPut)),
        );
    op.write("file", "test payload").await?;
    Ok(())
}

#[test]
fn provider_uris_require_explicit_credentials_when_config_loading_is_disabled() {
    for uri in [
        "s3://bucket/root?provider=custom&region=auto&endpoint=https%3A%2F%2Ft3.storage.dev&enable_virtual_host_style=true&disable_config_load=true",
        "r2://bucket/root?account_id=example-account&disable_config_load=true",
        "s3://bucket/root?provider=minio&endpoint=https%3A%2F%2Fminio.example.test&disable_config_load=true",
    ] {
        let error = registry().load(uri).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{uri}");
        assert!(
            error.to_string().contains(
                "access_key_id and secret_access_key are required when disable_config_load is true"
            ),
            "{error}"
        );

        let error = registry()
            .load((uri, [("access_key_id", "test-access")]))
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{uri}");
        assert!(
            error.to_string().contains("must be provided together"),
            "{error}"
        );

        registry()
            .load((
                uri,
                [
                    ("access_key_id", "test-access"),
                    ("secret_access_key", "test-secret"),
                ],
            ))
            .unwrap_or_else(|error| panic!("{uri}: {error}"));
    }
}

#[test]
fn provider_builders_require_explicit_credentials_when_config_loading_is_disabled() {
    for (scheme, result) in [
        (
            "tigris",
            Operator::new(
                S3::default()
                    .provider("custom")
                    .endpoint("https://t3.storage.dev")
                    .region("auto")
                    .bucket("bucket")
                    .disable_config_load(),
            ),
        ),
        (
            "r2",
            Operator::new(
                R2::default()
                    .bucket("bucket")
                    .account_id("example-account")
                    .disable_config_load(),
            ),
        ),
        (
            "minio",
            Operator::new(
                S3::default()
                    .provider("minio")
                    .bucket("bucket")
                    .endpoint("https://minio.example.test")
                    .disable_config_load(),
            ),
        ),
    ] {
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{scheme}");
        assert!(
            error.to_string().contains(
                "access_key_id and secret_access_key are required when disable_config_load is true"
            ),
            "{error}"
        );
    }
}

#[test]
fn minio_uri_can_disable_config_loading_in_anonymous_mode() {
    registry()
        .load("s3://bucket/root?provider=minio&endpoint=https%3A%2F%2Fminio.example.test&skip_signature=true&disable_config_load=true")
        .unwrap();
}

#[test]
fn invalid_provider_connection_options_fail_during_construction() {
    let cases: &[(&str, Options<'_>, &str)] = &[
        ("custom", &[("region", "us-east-1")], "endpoint is required"),
        (
            "minio",
            &[("endpoint", "127.0.0.1:9000")],
            "endpoint must be an HTTP(S) base URL",
        ),
        (
            "r2",
            &[("endpoint", "https://example.test?query=1")],
            "endpoint must be an HTTP(S) base URL",
        ),
        (
            "garage",
            &[("endpoint", "http://localhost:3900")],
            "region must not be empty",
        ),
        (
            "ionos",
            &[("region", "unknown")],
            "region has no documented default endpoint",
        ),
        (
            "custom",
            &[(
                "endpoint",
                "https://proxy.example.com/br-example.storage.c-6.us-east-2.aws.neon.tech",
            )],
            "region must not be empty",
        ),
        (
            "rustfs",
            &[
                ("endpoint", "http://localhost:9000"),
                ("secret_access_key", "test-secret"),
            ],
            "must be provided together",
        ),
        (
            "hetzner",
            &[("endpoint", "https://example.test")],
            "region must not be empty",
        ),
        (
            "oci",
            &[("region", "us-ashburn-1")],
            "namespace is required",
        ),
        ("spaces", &[], "region must not be empty"),
        (
            "supabase",
            &[("region", "local")],
            "project_ref is required",
        ),
        (
            "wasabi",
            &[("region", "unknown")],
            "region has no documented default endpoint",
        ),
        (
            "exoscale",
            &[("region", "invalid.zone")],
            "expected a lowercase DNS label",
        ),
        (
            "custom",
            &[
                ("region", "auto"),
                ("endpoint", "https://example.test?query=1"),
            ],
            "endpoint must be an HTTP(S) base URL",
        ),
        (
            "custom",
            &[
                ("region", "auto"),
                ("endpoint", "https://t3.storage.dev"),
                ("access_key_id", "test-access"),
            ],
            "must be provided together",
        ),
    ];
    for &(scheme, options, message) in cases {
        let error = registry()
            .load((
                match scheme {
                    "r2" | "oci" | "supabase" => format!("{scheme}://bucket/root"),
                    _ => format!("s3://bucket/root?provider={scheme}"),
                },
                options.iter().copied(),
            ))
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{scheme}");
        assert!(error.to_string().contains(message), "{error}");
    }
}

#[test]
fn native_coexisting_presets_reject_incomplete_or_incompatible_options() {
    let cases: &[(&str, Options<'_>, &str)] = &[
        (
            "s3://bucket/root?provider=custom&enable_virtual_host_style=true",
            &[("region", "cn-beijing")],
            "endpoint is required",
        ),
        (
            "s3://bucket/root?provider=custom&enable_virtual_host_style=true",
            &[("endpoint", "https://tos-s3-cn-beijing.volces.com")],
            "region must not be empty",
        ),
        (
            "s3://bucket/root?provider=cos",
            &[("region", "ap-guangzhou")],
            "numeric APPID suffix",
        ),
        (
            "s3://container/root?provider=swift",
            &[
                ("endpoint", "https://swift.example.com"),
                ("role_arn", "aws-role"),
            ],
            "role_arn",
        ),
        (
            "s3://bucket/root?provider=obs",
            &[("endpoint", "https://obs.example.test")],
            "region must not be empty",
        ),
        (
            "s3://bucket/root?provider=obs",
            &[("region", "cn-north-1.example.test")],
            "expected a lowercase DNS label",
        ),
        (
            "s3://bucket/root?provider=obs",
            &[("region", "cn-north-1"), ("session_token", "test-token")],
            "session_token requires both",
        ),
    ];
    for &(uri, options, message) in cases {
        let error = registry().load((uri, options.iter().copied())).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid, "{uri}");
        assert!(error.to_string().contains(message), "{error}");
    }
}

#[test]
fn explicit_endpoint_configs_reject_unsupported_options_and_redact_credentials() {
    for field in ["role_arn", "profile", "container_credentials_endpoint"] {
        let error = registry()
            .load((
                "s3://bucket?provider=custom&region=auto&endpoint=https%3A%2F%2Fexample.test",
                [(field, "true")],
            ))
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
        assert!(error.to_string().contains("AWS"));
    }

    let builder = S3::default()
        .provider("custom")
        .bucket("bucket")
        .access_key_id("test-access")
        .secret_access_key("test-secret");
    let debug = format!("{builder:?}");
    for secret in ["test-access", "test-secret"] {
        assert!(!debug.contains(secret));
    }
}

#[test]
fn preset_configs_reject_aws_only_fields_and_redact_credentials() {
    let error =
        SupabaseConfig::from_iter([("role_arn".to_owned(), "test-role".to_owned())]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConfigInvalid);
    assert!(error.to_string().contains("role_arn"));

    let builder = Supabase::default()
        .bucket("bucket")
        .access_key_id("test-access")
        .secret_access_key("test-secret")
        .session_token("test-user-jwt");
    let debug = format!("{builder:?}");
    for secret in ["test-access", "test-secret", "test-user-jwt"] {
        assert!(!debug.contains(secret));
    }
}

#[test]
fn requires_endpoint() {
    let err = Operator::new(S3::default().provider("minio").bucket("bucket")).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(err.to_string().contains("endpoint is required"));
}

#[test]
fn rejects_incomplete_credentials() {
    let err = Operator::new(
        S3::default()
            .provider("minio")
            .bucket("bucket")
            .endpoint("http://127.0.0.1:9000")
            .session_token("token"),
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(err.to_string().contains("session_token requires both"));
}

#[test]
fn rejects_credentials_in_anonymous_mode() {
    let err = Operator::new(
        S3::default()
            .provider("minio")
            .bucket("bucket")
            .endpoint("http://127.0.0.1:9000")
            .access_key_id("access")
            .secret_access_key("secret")
            .skip_signature(),
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    assert!(
        err.to_string()
            .contains("skip_signature cannot be combined with direct credentials")
    );
}

#[test]
fn minio_reports_s3_scheme() {
    let operator = Operator::new(
        S3::default()
            .provider("minio")
            .bucket("bucket")
            .endpoint("http://127.0.0.1:9000")
            .access_key_id("access")
            .secret_access_key("secret"),
    )
    .unwrap();
    assert_eq!(operator.info().scheme(), S3_SCHEME);
}

#[test]
fn provider_capabilities_and_identity() {
    for (provider, checksum, coexist, append) in [
        ("oss", false, true, true),
        ("custom", false, true, true),
        ("minio", true, false, true),
        ("seaweedfs", true, false, true),
        ("ceph-rgw", true, true, false),
    ] {
        let op = Operator::new(
            S3::default()
                .provider(provider)
                .bucket("bucket")
                .region("region")
                .endpoint("https://example.test"),
        )
        .unwrap();
        assert_eq!(op.info().scheme(), "s3");
        assert_eq!(op.info().capability().write_with_checksum(), checksum);
        assert_eq!(op.info().hints().file_and_dir_coexist(), coexist);
        assert_eq!(op.info().capability().write_can_append(), append);
    }
    for value in ["typo", "", "akamai", "r2"] {
        let err = registry()
            .load(format!("s3://bucket?provider={value}&region=us-east-1"))
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigInvalid);
    }
}
