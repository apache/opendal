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

#![doc(html_logo_url = "https://opendal.apache.org/img/logo.svg")]
#![doc = include_str!("../README.md")]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, doc(auto_cfg))]
#![deny(missing_docs)]

pub use opendal_core::*;

#[cfg(feature = "tests")]
pub extern crate opendal_testkit as tests;

/// Install the process-wide defaults provided by the facade crate.
///
/// The first call runs [`init_default_registry`], calls
/// [`install_default_runtime`] to install the enabled Tokio executor and
/// reqwest HTTP transport, then registers the `http` context factory if a
/// `http-transport-reqwest*` feature is enabled. Later calls leave the
/// installed defaults and factories in place.
///
/// The first installed executor and the first installed HTTP transport each
/// stay in effect as process-wide defaults. Applications that supply their own
/// can disable `auto-register-services` and install them first with
/// [`Executor::install_default`] and [`HttpTransporter::install_default`].
/// They can then call this function to install the remaining facade defaults,
/// call [`install_default_runtime`] for runtime defaults without the registry,
/// or call [`init_default_registry`] for services and layers alone.
///
/// Registration of the reqwest `http` context factory replaces an earlier
/// factory of the same name, even if a custom process-wide transport is
/// already installed. To keep a custom `http` context factory, use
/// [`OperatorRegistry::register_context`] after the first call. To replace
/// runtime resources on one operator, use [`Operator::with_context`].
///
/// When `auto-register-services` is enabled, a process constructor calls this
/// function before `main`. If the constructor is disabled or unavailable,
/// call it explicitly to make these defaults available before constructing
/// operators with [`Operator::from_uri`] or [`Operator::via_iter`].
///
/// # Typed builders and `wasm32`
///
/// If you build operators only with typed builders ([`Operator::new`]) and do
/// not use [`Operator::from_uri`] or [`Operator::via_iter`], call
/// [`install_default_runtime`] instead of [`install_default`] with
/// `auto-register-services` disabled. That installs the facade's enabled
/// executor and HTTP transport without referencing [`OperatorRegistry`],
/// allowing LTO to dead-code-eliminate the registry and configuration
/// deserializers.
///
/// Use [`install_default`] when [`Operator::from_uri`] or [`Operator::via_iter`]
/// needs the facade to register services, configuration-driven layers, or the
/// `http` context factory for `context.http.*` options. [`Operator::from_iter`]
/// selects the builder by type and skips the registry, but still deserializes
/// the configuration.
pub fn install_default() {
    static DEFAULTS_INIT: std::sync::Once = std::sync::Once::new();
    DEFAULTS_INIT.call_once(|| {
        init_default_registry();
        install_default_runtime();

        #[cfg(any(
            feature = "http-transport-reqwest",
            feature = "http-transport-reqwest-native-tls",
            feature = "http-transport-reqwest-rustls",
            feature = "http-transport-reqwest-rustls-no-provider"
        ))]
        opendal_http_transport_reqwest::register_http_context(OperatorRegistry::get());
    });
}

/// Install only the process-wide default runtime resources enabled on the
/// facade crate without initializing [`OperatorRegistry`].
///
/// The first call installs the Tokio executor if `executors-tokio` is enabled
/// and the reqwest HTTP transport if a `http-transport-reqwest*` feature is
/// enabled. Later calls leave the installed defaults in place.
///
/// Unlike [`install_default`], this function does not call
/// [`init_default_registry`] and does not register the `http` context factory
/// on [`OperatorRegistry`]. Applications that construct operators with typed
/// builders ([`Operator::new`]) and disable `auto-register-services` can call
/// this helper so LTO can eliminate [`OperatorRegistry`] and service
/// configuration deserializers from the binary (for example, on `wasm32`).
///
/// The first installed executor and the first installed HTTP transport each
/// stay in effect as process-wide defaults. Call [`Executor::install_default`]
/// or [`HttpTransporter::install_default`] beforehand to supply a custom
/// default, or use [`Operator::with_context`] per operator.
///
/// # Examples
///
/// For S3 on `wasm32` or other typed-builder applications, disable `opendal`'s
/// default features, enable `services-s3`, `reqsign-rustcrypto`, and
/// `http-transport-reqwest` (and check that no dependency re-enables
/// `auto-register-services` through Cargo feature unification):
///
/// ```
/// # #[cfg(all(feature = "services-s3", feature = "http-transport-reqwest"))]
/// # {
/// use opendal::{Operator, services::S3};
///
/// opendal::install_default_runtime();
/// let op = Operator::new(S3::default().bucket("example-bucket").region("us-east-1"))?;
/// # }
/// # Ok::<(), opendal::Error>(())
/// ```
pub fn install_default_runtime() {
    #[cfg(any(
        feature = "executors-tokio",
        feature = "http-transport-reqwest",
        feature = "http-transport-reqwest-native-tls",
        feature = "http-transport-reqwest-rustls",
        feature = "http-transport-reqwest-rustls-no-provider"
    ))]
    {
        static RUNTIME_INIT: std::sync::Once = std::sync::Once::new();
        RUNTIME_INIT.call_once(|| {
            #[cfg(feature = "executors-tokio")]
            opendal_executor_tokio::install_default();

            #[cfg(any(
                feature = "http-transport-reqwest",
                feature = "http-transport-reqwest-native-tls",
                feature = "http-transport-reqwest-rustls",
                feature = "http-transport-reqwest-rustls-no-provider"
            ))]
            opendal_http_transport_reqwest::install_default();
        });
    }
}

#[cfg(all(
    test,
    feature = "auto-register-services",
    feature = "executors-tokio",
    not(target_arch = "wasm32")
))]
mod default_executor_tests {
    #[tokio::test]
    async fn default_executor_runs_concurrent_reads() -> crate::Result<()> {
        let op = crate::Operator::via_iter("memory", [])?;
        op.write("file", "abcdefgh").await?;
        let content = op
            .read_with("file")
            .range(0..8)
            .chunk(2)
            .concurrent(2)
            .await?;
        assert_eq!(content.to_bytes(), "abcdefgh");
        Ok(())
    }
}

/// Register the facade's enabled services and configuration-driven layers in
/// the global [`OperatorRegistry`].
///
/// This function always registers `memory` and `capability_override`. It also
/// registers services enabled by `services-*` features on the current target
/// and the optional configuration layers `aimd`, `chaos`, `checksum`,
/// `concurrent_limit`, `hedge`, `logging`, `mime_guess`, `retry`,
/// `sanity_check`, `tail_cut`, `throttle`, `timeout`, and `tracing` when their
/// corresponding `layers-*` features are enabled.
///
/// The first call replaces earlier registrations for those service and layer
/// names. Register your own replacements after initialization to keep them
/// across subsequent calls.
///
/// Use [`install_default`] to also install the process-wide runtime defaults
/// and the reqwest `http` context factory, or [`install_default_runtime`] to
/// install only the runtime defaults without initializing the registry. The
/// `auto-register-services` constructor normally calls [`install_default`]
/// before `main`. Some linkers omit constructors from `staticlib` builds, so
/// call it explicitly if you need those defaults in such a build.
pub fn init_default_registry() {
    static DEFAULT_REGISTRY_INIT: std::sync::Once = std::sync::Once::new();
    DEFAULT_REGISTRY_INIT.call_once(|| init_default_registry_inner(OperatorRegistry::get()));
}

fn init_default_registry_inner(registry: &OperatorRegistry) {
    opendal_core::services::register_memory_service(registry);

    #[cfg(feature = "services-aliyun-drive")]
    opendal_service_aliyun_drive::register_aliyun_drive_service(registry);

    #[cfg(feature = "services-azblob")]
    opendal_service_azblob::register_azblob_service(registry);

    #[cfg(feature = "services-azdls")]
    opendal_service_azdls::register_azdls_service(registry);

    #[cfg(feature = "services-azfile")]
    opendal_service_azfile::register_azfile_service(registry);

    #[cfg(feature = "services-b2")]
    opendal_service_b2::register_b2_service(registry);

    #[cfg(feature = "services-baidu-netdisk")]
    opendal_service_baidu_netdisk::register_baidu_netdisk_service(registry);

    #[cfg(feature = "services-cacache")]
    opendal_service_cacache::register_cacache_service(registry);

    #[cfg(feature = "services-cloudflare-kv")]
    opendal_service_cloudflare_kv::register_cloudflare_kv_service(registry);

    #[cfg(feature = "services-compfs")]
    opendal_service_compfs::register_compfs_service(registry);

    #[cfg(feature = "services-cos")]
    opendal_service_cos::register_cos_service(registry);

    #[cfg(feature = "services-d1")]
    opendal_service_d1::register_d1_service(registry);

    #[cfg(feature = "services-dashmap")]
    opendal_service_dashmap::register_dashmap_service(registry);

    #[cfg(feature = "services-dbfs")]
    opendal_service_dbfs::register_dbfs_service(registry);

    #[cfg(feature = "services-dropbox")]
    opendal_service_dropbox::register_dropbox_service(registry);

    #[cfg(feature = "services-etcd")]
    opendal_service_etcd::register_etcd_service(registry);

    #[cfg(feature = "services-foundationdb")]
    opendal_service_foundationdb::register_foundationdb_service(registry);

    #[cfg(feature = "services-foyer")]
    opendal_service_foyer::register_foyer_service(registry);

    #[cfg(feature = "services-fs")]
    opendal_service_fs::register_fs_service(registry);

    #[cfg(feature = "services-ftp")]
    opendal_service_ftp::register_ftp_service(registry);

    #[cfg(feature = "services-gcs")]
    opendal_service_gcs::register_gcs_service(registry);

    #[cfg(feature = "services-gcs-grpc")]
    opendal_service_gcs_grpc::register_gcs_grpc_service(registry);

    #[cfg(feature = "services-gdrive")]
    opendal_service_gdrive::register_gdrive_service(registry);

    #[cfg(feature = "services-ghac")]
    opendal_service_ghac::register_ghac_service(registry);

    #[cfg(feature = "services-git")]
    opendal_service_git::register_git_service(registry);

    #[cfg(feature = "services-github")]
    opendal_service_github::register_github_service(registry);

    #[cfg(feature = "services-goosefs")]
    opendal_service_goosefs::register_goosefs_service(registry);

    #[cfg(feature = "services-gridfs")]
    opendal_service_gridfs::register_gridfs_service(registry);

    #[cfg(feature = "services-hdfs")]
    opendal_service_hdfs::register_hdfs_service(registry);

    #[cfg(feature = "services-hdfs-native")]
    opendal_service_hdfs_native::register_hdfs_native_service(registry);

    #[cfg(feature = "services-http")]
    opendal_service_http::register_http_service(registry);

    #[cfg(feature = "services-hf")]
    opendal_service_hf::register_hf_service(registry);

    #[cfg(all(feature = "services-hf3fs", target_os = "linux"))]
    opendal_service_hf3fs::register_hf3fs_service(registry);

    #[cfg(feature = "services-koofr")]
    opendal_service_koofr::register_koofr_service(registry);

    #[cfg(feature = "services-lakefs")]
    opendal_service_lakefs::register_lakefs_service(registry);

    #[cfg(feature = "services-memcached")]
    opendal_service_memcached::register_memcached_service(registry);

    #[cfg(feature = "services-mini-moka")]
    opendal_service_mini_moka::register_mini_moka_service(registry);

    #[cfg(feature = "services-moka")]
    opendal_service_moka::register_moka_service(registry);

    #[cfg(feature = "services-mongodb")]
    opendal_service_mongodb::register_mongodb_service(registry);

    #[cfg(feature = "services-mysql")]
    opendal_service_mysql::register_mysql_service(registry);

    #[cfg(feature = "services-obs")]
    opendal_service_obs::register_obs_service(registry);

    #[cfg(feature = "services-onedrive")]
    opendal_service_onedrive::register_onedrive_service(registry);

    #[cfg(feature = "services-oss")]
    opendal_service_oss::register_oss_service(registry);

    #[cfg(feature = "services-pcloud")]
    opendal_service_pcloud::register_pcloud_service(registry);

    #[cfg(feature = "services-persy")]
    opendal_service_persy::register_persy_service(registry);

    #[cfg(feature = "services-postgresql")]
    opendal_service_postgresql::register_postgresql_service(registry);

    #[cfg(feature = "services-redb")]
    opendal_service_redb::register_redb_service(registry);

    #[cfg(feature = "services-remotestorage")]
    opendal_service_remotestorage::register_remotestorage_service(registry);

    #[cfg(feature = "services-rocksdb")]
    opendal_service_rocksdb::register_rocksdb_service(registry);

    #[cfg(feature = "services-s3")]
    opendal_service_s3::register_s3_service(registry);

    #[cfg(feature = "services-r2")]
    opendal_service_s3::register_r2_service(registry);

    #[cfg(feature = "services-oci")]
    opendal_service_s3::register_oci_service(registry);

    #[cfg(feature = "services-supabase")]
    opendal_service_s3::register_supabase_service(registry);

    #[cfg(feature = "services-seafile")]
    opendal_service_seafile::register_seafile_service(registry);

    #[cfg(feature = "services-sftp")]
    opendal_service_sftp::register_sftp_service(registry);

    #[cfg(feature = "services-sled")]
    opendal_service_sled::register_sled_service(registry);

    #[cfg(feature = "services-sqlite")]
    opendal_service_sqlite::register_sqlite_service(registry);

    #[cfg(feature = "services-surrealdb")]
    opendal_service_surrealdb::register_surrealdb_service(registry);

    #[cfg(feature = "services-swift")]
    opendal_service_swift::register_swift_service(registry);

    #[cfg(feature = "services-tos")]
    opendal_service_tos::register_tos_service(registry);

    #[cfg(feature = "services-upyun")]
    opendal_service_upyun::register_upyun_service(registry);

    #[cfg(feature = "services-vercel-artifacts")]
    opendal_service_vercel_artifacts::register_vercel_artifacts_service(registry);

    #[cfg(feature = "services-vercel-blob")]
    opendal_service_vercel_blob::register_vercel_blob_service(registry);

    #[cfg(feature = "services-webdav")]
    opendal_service_webdav::register_webdav_service(registry);

    #[cfg(feature = "services-webhdfs")]
    opendal_service_webhdfs::register_webhdfs_service(registry);

    #[cfg(feature = "services-yandex-disk")]
    opendal_service_yandex_disk::register_yandex_disk_service(registry);

    #[cfg(all(target_arch = "wasm32", feature = "services-opfs"))]
    opendal_service_opfs::register_opfs_service(registry);

    #[cfg(any(feature = "services-redis", feature = "services-redis-native-tls"))]
    opendal_service_redis::register_redis_service(registry);

    #[cfg(feature = "layers-aimd")]
    opendal_layer_aimd::register_aimd_layer(registry);

    opendal_core::layers::register_capability_override_layer(registry);

    #[cfg(feature = "layers-chaos")]
    opendal_layer_chaos::register_chaos_layer(registry);

    #[cfg(feature = "layers-checksum")]
    opendal_layer_checksum::register_checksum_layer(registry);

    #[cfg(feature = "layers-concurrent-limit")]
    opendal_layer_concurrent_limit::register_concurrent_limit_layer(registry);

    #[cfg(feature = "layers-hedge")]
    opendal_layer_hedge::register_hedge_layer(registry);

    #[cfg(feature = "layers-logging")]
    opendal_layer_logging::register_logging_layer(registry);

    #[cfg(feature = "layers-mime-guess")]
    opendal_layer_mime_guess::register_mime_guess_layer(registry);

    #[cfg(feature = "layers-retry")]
    opendal_layer_retry::register_retry_layer(registry);

    #[cfg(feature = "layers-sanity-check")]
    opendal_layer_sanity_check::register_sanity_check_layer(registry);

    #[cfg(feature = "layers-tail-cut")]
    opendal_layer_tail_cut::register_tail_cut_layer(registry);

    #[cfg(feature = "layers-throttle")]
    opendal_layer_throttle::register_throttle_layer(registry);

    #[cfg(feature = "layers-timeout")]
    opendal_layer_timeout::register_timeout_layer(registry);

    #[cfg(feature = "layers-tracing")]
    opendal_layer_tracing::register_tracing_layer(registry);
}

#[cfg(feature = "auto-register-services")]
#[ctor::ctor(unsafe)]
fn register_default_operator_registry() {
    install_default();
}

/// Service builders enabled through `services-*` Cargo features.
///
/// [`Memory`](services::Memory) is always available. Other builders are
/// re-exported when their matching facade feature is enabled; for example,
/// `services-r2` enables the `R2` builder.
///
/// Pass a configured builder to [`Operator::new`]. The facade automatically
/// registers enabled services for [`Operator::from_uri`] and
/// [`Operator::via_iter`] when the `auto-register-services` feature is enabled.
pub mod services {
    pub use opendal_core::services::*;
    #[cfg(feature = "services-aliyun-drive")]
    pub use opendal_service_aliyun_drive::*;
    #[cfg(feature = "services-azblob")]
    pub use opendal_service_azblob::*;
    #[cfg(feature = "services-azdls")]
    pub use opendal_service_azdls::*;
    #[cfg(feature = "services-azfile")]
    pub use opendal_service_azfile::*;
    #[cfg(feature = "services-b2")]
    pub use opendal_service_b2::*;
    #[cfg(feature = "services-baidu-netdisk")]
    pub use opendal_service_baidu_netdisk::*;
    #[cfg(feature = "services-cacache")]
    pub use opendal_service_cacache::*;
    #[cfg(feature = "services-cloudflare-kv")]
    pub use opendal_service_cloudflare_kv::*;
    #[cfg(feature = "services-compfs")]
    pub use opendal_service_compfs::*;
    #[cfg(feature = "services-cos")]
    pub use opendal_service_cos::*;
    #[cfg(feature = "services-d1")]
    pub use opendal_service_d1::*;
    #[cfg(feature = "services-dashmap")]
    pub use opendal_service_dashmap::*;
    #[cfg(feature = "services-dbfs")]
    pub use opendal_service_dbfs::*;
    #[cfg(feature = "services-dropbox")]
    pub use opendal_service_dropbox::*;
    #[cfg(feature = "services-etcd")]
    pub use opendal_service_etcd::*;
    #[cfg(feature = "services-foundationdb")]
    pub use opendal_service_foundationdb::*;
    #[cfg(feature = "services-foyer")]
    pub use opendal_service_foyer::*;
    #[cfg(feature = "services-fs")]
    pub use opendal_service_fs::*;
    #[cfg(feature = "services-ftp")]
    pub use opendal_service_ftp::*;
    #[cfg(feature = "services-gcs")]
    pub use opendal_service_gcs::*;
    #[cfg(feature = "services-gcs-grpc")]
    pub use opendal_service_gcs_grpc::*;
    #[cfg(feature = "services-gdrive")]
    pub use opendal_service_gdrive::*;
    #[cfg(feature = "services-ghac")]
    pub use opendal_service_ghac::*;
    #[cfg(feature = "services-git")]
    pub use opendal_service_git::*;
    #[cfg(feature = "services-github")]
    pub use opendal_service_github::*;
    #[cfg(feature = "services-goosefs")]
    pub use opendal_service_goosefs::*;
    #[cfg(feature = "services-gridfs")]
    pub use opendal_service_gridfs::*;
    #[cfg(feature = "services-hdfs")]
    pub use opendal_service_hdfs::*;
    #[cfg(feature = "services-hdfs-native")]
    pub use opendal_service_hdfs_native::*;
    #[cfg(feature = "services-hf")]
    pub use opendal_service_hf::*;
    #[cfg(all(feature = "services-hf3fs", target_os = "linux"))]
    pub use opendal_service_hf3fs::*;
    #[cfg(feature = "services-http")]
    pub use opendal_service_http::*;
    #[cfg(feature = "services-koofr")]
    pub use opendal_service_koofr::*;
    #[cfg(feature = "services-lakefs")]
    pub use opendal_service_lakefs::*;
    #[cfg(feature = "services-memcached")]
    pub use opendal_service_memcached::*;
    #[cfg(feature = "services-mini-moka")]
    pub use opendal_service_mini_moka::*;
    #[cfg(feature = "services-moka")]
    pub use opendal_service_moka::*;
    #[cfg(feature = "services-mongodb")]
    pub use opendal_service_mongodb::*;
    #[cfg(feature = "services-mysql")]
    pub use opendal_service_mysql::*;
    #[cfg(feature = "services-obs")]
    pub use opendal_service_obs::*;
    #[cfg(feature = "services-onedrive")]
    pub use opendal_service_onedrive::*;
    #[cfg(all(target_arch = "wasm32", feature = "services-opfs"))]
    pub use opendal_service_opfs::*;
    #[cfg(feature = "services-oss")]
    pub use opendal_service_oss::*;
    #[cfg(feature = "services-pcloud")]
    pub use opendal_service_pcloud::*;
    #[cfg(feature = "services-persy")]
    pub use opendal_service_persy::*;
    #[cfg(feature = "services-postgresql")]
    pub use opendal_service_postgresql::*;
    #[cfg(feature = "services-redb")]
    pub use opendal_service_redb::*;
    #[cfg(any(feature = "services-redis", feature = "services-redis-native-tls"))]
    pub use opendal_service_redis::*;
    #[cfg(feature = "services-remotestorage")]
    pub use opendal_service_remotestorage::*;
    #[cfg(feature = "services-rocksdb")]
    pub use opendal_service_rocksdb::*;
    #[cfg(feature = "services-oci")]
    pub use opendal_service_s3::{OCI_SCHEME, Oci, OciConfig, register_oci_service};
    #[cfg(feature = "services-r2")]
    pub use opendal_service_s3::{R2, R2_SCHEME, R2Config, register_r2_service};
    #[cfg(feature = "services-s3")]
    pub use opendal_service_s3::{S3, S3_SCHEME, S3Config, register_s3_service, reqsign_aws_v4};
    #[cfg(feature = "services-supabase")]
    pub use opendal_service_s3::{
        SUPABASE_SCHEME, Supabase, SupabaseConfig, register_supabase_service,
    };
    #[cfg(feature = "services-seafile")]
    pub use opendal_service_seafile::*;
    #[cfg(feature = "services-sftp")]
    pub use opendal_service_sftp::*;
    #[cfg(feature = "services-sled")]
    pub use opendal_service_sled::*;
    #[cfg(feature = "services-sqlite")]
    pub use opendal_service_sqlite::*;
    #[cfg(feature = "services-surrealdb")]
    pub use opendal_service_surrealdb::*;
    #[cfg(feature = "services-swift")]
    pub use opendal_service_swift::*;
    #[cfg(feature = "services-tos")]
    pub use opendal_service_tos::*;
    #[cfg(feature = "services-upyun")]
    pub use opendal_service_upyun::*;
    #[cfg(feature = "services-vercel-artifacts")]
    pub use opendal_service_vercel_artifacts::*;
    #[cfg(feature = "services-vercel-blob")]
    pub use opendal_service_vercel_blob::*;
    #[cfg(feature = "services-webdav")]
    pub use opendal_service_webdav::*;
    #[cfg(feature = "services-webhdfs")]
    pub use opendal_service_webhdfs::*;
    #[cfg(feature = "services-yandex-disk")]
    pub use opendal_service_yandex_disk::*;
}

#[cfg(test)]
mod service_feature_tests {
    use super::*;

    #[test]
    fn registers_enabled_s3_provider_schemes() {
        init_default_registry();
        let schemes = OperatorRegistry::get().schemes();

        assert!(schemes.contains("memory"));

        #[cfg(feature = "services-s3")]
        {
            let chain =
                reqsign_core::ProvideCredentialChain::<services::reqsign_aws_v4::Credential>::new();
            let _ = services::S3::default()
                .credential_provider(services::reqsign_aws_v4::StaticCredentialProvider::new(
                    "ak", "sk",
                ))
                .credential_provider(chain);
            assert!(schemes.contains("s3"));
        }
        #[cfg(not(feature = "services-s3"))]
        assert!(!schemes.contains("s3"));

        #[cfg(feature = "services-r2")]
        {
            let _ = services::R2::default();
            assert!(schemes.contains("r2"));
        }
        #[cfg(not(feature = "services-r2"))]
        assert!(!schemes.contains("r2"));

        for scheme in [
            "akamai",
            "b2-s3",
            "ceph-rgw",
            "cos-s3",
            "exoscale",
            "garage",
            "gcs-s3",
            "hetzner",
            "ibm-cos",
            "idrive-e2",
            "ionos",
            "lakefs-s3",
            "minio",
            "neon",
            "obs-s3",
            "oss-s3",
            "ovhcloud",
            "qingstor",
            "rustfs",
            "scaleway",
            "seaweedfs",
            "spaces",
            "storj",
            "swift-s3api",
            "tigris",
            "tos-s3",
            "wasabi",
        ] {
            assert!(!schemes.contains(scheme), "{scheme}");
        }
        for (scheme, enabled) in [
            ("oci", cfg!(feature = "services-oci")),
            ("supabase", cfg!(feature = "services-supabase")),
            ("b2", cfg!(feature = "services-b2")),
            ("cos", cfg!(feature = "services-cos")),
            ("cosn", cfg!(feature = "services-cos")),
            ("gcs", cfg!(feature = "services-gcs")),
            ("gcs-grpc", cfg!(feature = "services-gcs-grpc")),
            ("lakefs", cfg!(feature = "services-lakefs")),
            ("obs", cfg!(feature = "services-obs")),
            ("oss", cfg!(feature = "services-oss")),
            ("swift", cfg!(feature = "services-swift")),
            ("tos", cfg!(feature = "services-tos")),
        ] {
            assert_eq!(schemes.contains(scheme), enabled, "{scheme}");
        }

        #[cfg(feature = "services-obs")]
        {
            let op = Operator::from_uri((
                "obs://example-bucket/root",
                [("endpoint", "https://obs.cn-north-1.myhuaweicloud.com")],
            ))
            .unwrap();
            assert_eq!(op.info().scheme(), "obs");
            assert_eq!(op.info().name(), "example-bucket");
            assert_eq!(op.info().root(), "/root/");
        }

        #[cfg(feature = "services-s3")]
        {
            let op = Operator::from_uri("s3://example-bucket/root?provider=obs&region=cn-north-1")
                .unwrap();
            assert_eq!(op.info().scheme(), "s3");
            assert_eq!(op.info().name(), "example-bucket");
            assert_eq!(op.info().root(), "/root/");

            let op = Operator::via_iter(
                "s3",
                [
                    ("provider".to_owned(), "obs".to_owned()),
                    ("bucket".to_owned(), "example-bucket".to_owned()),
                    ("region".to_owned(), "cn-north-1".to_owned()),
                ],
            )
            .unwrap();
            assert_eq!(op.info().scheme(), "s3");
            assert_eq!(op.info().name(), "example-bucket");
            assert_eq!(op.info().root(), "/");
        }

        #[cfg(feature = "services-s3")]
        {
            let op = Operator::from_uri("s3://example-bucket/root?provider=custom&endpoint=https%3A%2F%2Ft3.storage.dev&region=auto&enable_virtual_host_style=true").unwrap();
            assert_eq!(op.info().scheme(), "s3");
            assert_eq!(op.info().name(), "example-bucket");
            assert_eq!(op.info().root(), "/root/");
        }
    }

    #[cfg(all(
        feature = "services-b2",
        feature = "services-cos",
        feature = "services-gcs",
        feature = "services-lakefs",
        feature = "services-oss",
        feature = "services-swift",
        feature = "services-tos",
    ))]
    #[test]
    fn native_uris_still_use_native_builders() -> Result<()> {
        init_default_registry();

        type Options<'a> = &'a [(&'a str, &'a str)];
        let cases: &[(&str, Options<'_>, &str)] = &[
            (
                "b2://example-bucket/root",
                &[
                    ("bucket_id", "bucket-id"),
                    ("application_key_id", "app-id"),
                    ("application_key", "app-key"),
                ],
                "b2",
            ),
            (
                "cos://example-bucket-1250000000/root",
                &[("endpoint", "https://cos.ap-guangzhou.myqcloud.com")],
                "cos",
            ),
            (
                "cosn://example-bucket-1250000000/root",
                &[("endpoint", "https://cos.ap-guangzhou.myqcloud.com")],
                "cos",
            ),
            ("gcs://example-bucket/root", &[], "gcs"),
            (
                "lakefs://lakefs.example.com/repo/dev/root",
                &[("username", "test-user"), ("password", "test-secret")],
                "lakefs",
            ),
            (
                "oss://example-bucket/root",
                &[("endpoint", "https://oss-cn-hangzhou.aliyuncs.com")],
                "oss",
            ),
            (
                "swift://swift.example.com/container/root",
                &[("token", "swift-token")],
                "swift",
            ),
            ("tos://example-bucket/root", &[], "tos"),
        ];
        for &(uri, options, scheme) in cases {
            let op = Operator::from_uri((uri, options.iter().copied()))?;
            assert_eq!(op.info().scheme(), scheme, "{uri}");
        }
        #[cfg(feature = "services-gcs-grpc")]
        {
            let op = Operator::from_uri("gcs-grpc://example-bucket/root")?;
            assert_eq!(op.info().scheme(), "gcs-grpc");
        }
        Ok(())
    }

    #[cfg(feature = "services-s3")]
    #[test]
    fn garage_builds_from_uri_iter_and_typed_config() {
        use crate::services::{S3, S3_SCHEME, S3Config};
        let options = [
            ("provider", "garage"),
            ("endpoint", "http://127.0.0.1:3900"),
            ("region", "garage"),
        ];
        let from_uri = Operator::from_uri(("s3://example-bucket/root", options)).unwrap();
        let from_iter = Operator::via_iter(
            S3_SCHEME,
            options
                .into_iter()
                .chain([("bucket", "example-bucket"), ("root", "root")])
                .map(|(key, value)| (key.to_owned(), value.to_owned())),
        )
        .unwrap();
        let mut config = S3Config::default();
        config.provider = Some("garage".into());
        config.bucket = "example-bucket".into();
        config.root = Some("root".into());
        config.endpoint = Some("http://127.0.0.1:3900".into());
        config.region = Some("garage".into());
        let from_config = Operator::from_config(config).unwrap();
        let from_builder = Operator::new(
            S3::default()
                .provider("garage")
                .bucket("example-bucket")
                .root("root")
                .endpoint("http://127.0.0.1:3900")
                .region("garage"),
        )
        .unwrap();

        for op in [from_uri, from_iter, from_config, from_builder] {
            assert_eq!(op.info().scheme(), S3_SCHEME);
            assert_eq!(op.info().name(), "example-bucket");
            assert_eq!(op.info().root(), "/root/");
        }
    }
}

/// Layers enabled through `layers-*` Cargo features.
///
/// A layer adds cross-service behavior to an [`Operator`]. Enable the matching
/// facade feature, construct the layer, and pass it to [`Operator::layer`].
/// Layer order is observable, so review each layer's composition notes when
/// combining retries, timeouts, caching, or observability.
pub mod layers {
    pub use opendal_core::layers::*;
    #[cfg(feature = "layers-aimd")]
    pub use opendal_layer_aimd::*;
    #[cfg(feature = "layers-async-backtrace")]
    pub use opendal_layer_async_backtrace::*;
    #[cfg(feature = "layers-await-tree")]
    pub use opendal_layer_await_tree::*;
    #[cfg(feature = "layers-cache")]
    pub use opendal_layer_cache::{CacheDecision, CacheLayer, CachePolicy, CacheReadRequest};
    #[cfg(feature = "layers-chaos")]
    pub use opendal_layer_chaos::*;
    #[cfg(feature = "layers-checksum")]
    pub use opendal_layer_checksum::*;
    #[cfg(feature = "layers-concurrent-limit")]
    pub use opendal_layer_concurrent_limit::*;
    #[cfg(all(target_os = "linux", feature = "layers-dtrace"))]
    pub use opendal_layer_dtrace::*;
    #[cfg(feature = "layers-fastmetrics")]
    pub use opendal_layer_fastmetrics::*;
    #[cfg(feature = "layers-fastrace")]
    pub use opendal_layer_fastrace::*;
    #[cfg(feature = "layers-foyer")]
    pub use opendal_layer_foyer::*;
    #[cfg(feature = "layers-hedge")]
    pub use opendal_layer_hedge::*;
    #[cfg(feature = "layers-hotpath")]
    pub use opendal_layer_hotpath::*;
    #[cfg(feature = "layers-immutable-index")]
    pub use opendal_layer_immutable_index::*;
    #[cfg(feature = "layers-logging")]
    pub use opendal_layer_logging::*;
    #[cfg(feature = "layers-metrics")]
    pub use opendal_layer_metrics::*;
    #[cfg(feature = "layers-mime-guess")]
    pub use opendal_layer_mime_guess::*;
    #[cfg(feature = "layers-otel-metrics")]
    pub use opendal_layer_otelmetrics::*;
    #[cfg(feature = "layers-otel-trace")]
    pub use opendal_layer_oteltrace::*;
    #[cfg(feature = "layers-prometheus")]
    pub use opendal_layer_prometheus::*;
    #[cfg(feature = "layers-prometheus-client")]
    pub use opendal_layer_prometheus_client::*;
    #[cfg(feature = "layers-retry")]
    pub use opendal_layer_retry::*;
    #[cfg(feature = "layers-route")]
    pub use opendal_layer_route::*;
    #[cfg(feature = "layers-sanity-check")]
    pub use opendal_layer_sanity_check::*;
    #[cfg(feature = "layers-tail-cut")]
    pub use opendal_layer_tail_cut::*;
    #[cfg(feature = "layers-throttle")]
    pub use opendal_layer_throttle::*;
    #[cfg(feature = "layers-timeout")]
    pub use opendal_layer_timeout::*;
    #[cfg(feature = "layers-tracing")]
    pub use opendal_layer_tracing::*;
}
