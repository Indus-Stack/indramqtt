//! Unit and integration tests for CX-08: OLTP TLS and fail-closed security defaults
//! across PostgreSQL, MySQL, MSSQL, and Oracle transports.

use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use broker_connectors::cloud_tls::TlsClientOptions;
use broker_connectors::mysql::{build_mysql_ssl_opts, DriverMySqlTransport};
use broker_connectors::postgres::{DriverPgTransport, PgConnectionSettings};
use broker_connectors_enterprise::mssql::{
    DriverMssqlTransport, MssqlAuth, MssqlQueryMode, MssqlSinkConfig, PooledMssqlTransport,
};
use broker_connectors_enterprise::oracle::DriverOracleTransport;

struct TestPki {
    ca_pem: String,
    cli_pem: String,
    cli_key: String,
}

fn test_pki() -> &'static TestPki {
    static PKI: OnceLock<TestPki> = OnceLock::new();
    PKI.get_or_init(|| {
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "indramqtt-cx08-ca");
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();

        let cli_key = rcgen::KeyPair::generate().unwrap();
        let mut cli_params =
            rcgen::CertificateParams::new(vec!["cx08-client".to_string()]).unwrap();
        cli_params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(std::net::IpAddr::V4(
                Ipv4Addr::LOCALHOST,
            )));
        let cli_cert = cli_params.signed_by(&cli_key, &ca_cert, &ca_key).unwrap();

        TestPki {
            ca_pem: ca_cert.pem(),
            cli_pem: cli_cert.pem(),
            cli_key: cli_key.serialize_pem(),
        }
    })
}

fn write_pem_files(tag: &str) -> (PathBuf, PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!("indramqtt-cx08-{}-{tag}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let pki = test_pki();
    let ca_path = dir.join(format!("{tag}-ca.pem"));
    let cert_path = dir.join(format!("{tag}-cli.pem"));
    let key_path = dir.join(format!("{tag}-cli.key"));
    std::fs::write(&ca_path, &pki.ca_pem).expect("write ca");
    std::fs::write(&cert_path, &pki.cli_pem).expect("write cert");
    std::fs::write(&key_path, &pki.cli_key).expect("write key");
    (ca_path, cert_path, key_path)
}

#[test]
fn cx08_postgres_custom_ca_mtls_and_fail_closed() {
    let (ca_path, cert_path, key_path) = write_pem_files("pg");
    let tls = TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path.clone()),
        client_cert_file: Some(cert_path.clone()),
        client_key_file: Some(key_path),
        source_policy: Default::default(),
    };
    assert!(
        tls.build_client_config().is_ok(),
        "custom rcgen CA + mTLS PEM must build client_config"
    );

    let settings = PgConnectionSettings {
        host: "127.0.0.1".to_string(),
        port: 5432,
        user: "postgres".to_string(),
        password: "secret".to_string(),
        database: "telemetry".to_string(),
        use_tls: true,
        tls: Some(tls),
    };
    assert!(DriverPgTransport::from_settings(settings.clone(), 1).is_ok());

    // Fail closed on missing PEM file.
    let missing = TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(PathBuf::from("/nonexistent/cx08-ca.pem")),
        client_cert_file: None,
        client_key_file: None,
        source_policy: Default::default(),
    };
    assert!(missing.build_client_config().is_err());
    let mut bad_settings = settings.clone();
    bad_settings.tls = Some(missing);
    assert!(DriverPgTransport::from_settings(bad_settings, 1).is_err());

    // Fail closed on cert-without-key.
    let half_mtls = TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path),
        client_cert_file: Some(cert_path),
        client_key_file: None,
        source_policy: Default::default(),
    };
    assert!(half_mtls.build_client_config().is_err());
    let mut half_settings = settings;
    half_settings.tls = Some(half_mtls);
    assert!(DriverPgTransport::from_settings(half_settings, 1).is_err());
}

#[test]
fn cx08_mysql_ssl_opts_custom_ca_and_no_crypto_provider_panic() {
    let (ca_path, cert_path, key_path) = write_pem_files("mysql");
    let tls_peer = TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path.clone()),
        client_cert_file: Some(cert_path.clone()),
        client_key_file: Some(key_path),
        source_policy: Default::default(),
    };
    let ssl_opts = build_mysql_ssl_opts(&tls_peer).expect("build_mysql_ssl_opts peer");
    assert!(!ssl_opts.accept_invalid_certs());
    assert_eq!(ssl_opts.root_certs().len(), 1);
    assert!(ssl_opts.client_identity().is_some());

    // Constructing DriverMySqlTransport with TLS enabled must not panic
    // CryptoProvider::from_crate_features() (aws-lc-rs only, zero ring conflict).
    let transport = DriverMySqlTransport::from_parts(
        "127.0.0.1",
        3306,
        "root",
        "secret",
        "telemetry",
        1,
        Some(&tls_peer),
    );
    assert!(transport.is_ok());

    let tls_none = TlsClientOptions {
        enable: true,
        verify_peer: false,
        ca_cert_file: Some(ca_path),
        client_cert_file: None,
        client_key_file: None,
        source_policy: Default::default(),
    };
    let ssl_none = build_mysql_ssl_opts(&tls_none).expect("build_mysql_ssl_opts verify_none");
    assert!(ssl_none.accept_invalid_certs());
    assert!(ssl_none.skip_domain_validation());

    // Fail closed on cert-without-key.
    let half = TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: None,
        client_cert_file: Some(cert_path),
        client_key_file: None,
        source_policy: Default::default(),
    };
    assert!(build_mysql_ssl_opts(&half).is_err());
}

#[test]
fn cx08_mssql_defaults_trust_server_certificate_false_and_encryption_off() {
    let raw = r#"{
        "host": "127.0.0.1",
        "database": "telemetry",
        "table_template": "dbo.Events",
        "auth": {"type": "sql_password", "username": "sa", "password": "pw"},
        "query_mode": {"mode": "insertjson"}
    }"#;
    let cfg: MssqlSinkConfig = serde_json::from_str(raw).expect("deserialize MssqlSinkConfig");
    assert!(
        !cfg.trust_server_certificate,
        "MssqlSinkConfig must default trust_server_certificate to false"
    );

    let default_transport = DriverMssqlTransport::new(&cfg).expect("default transport");
    assert_eq!(
        default_transport.effective_encryption_level(),
        tiberius::EncryptionLevel::NotSupported
    );

    let off_transport = DriverMssqlTransport::new(&cfg)
        .expect("off transport")
        .with_encryption_off(true);
    assert_eq!(
        off_transport.effective_encryption_level(),
        tiberius::EncryptionLevel::Off
    );

    let pooled_off = PooledMssqlTransport::new_with_encryption_off(&cfg, 1, true);
    assert!(pooled_off.is_ok());

    let explicit_trust = MssqlSinkConfig {
        host: "127.0.0.1".to_string(),
        port: Some(1433),
        database: "telemetry".to_string(),
        table_template: "dbo.Events".to_string(),
        auth: MssqlAuth::SqlPassword {
            username: "sa".to_string(),
            password: "pw".to_string(),
        },
        query_mode: MssqlQueryMode::InsertJson,
        trust_server_certificate: true,
        batch_size: Some(1),
        batch_bytes: None,
        linger_ms: Some(0),
        max_retries: Some(1),
        initial_backoff_ms: None,
        max_backoff_ms: None,
        timeout_ms: None,
    };
    assert!(explicit_trust.trust_server_certificate);
}

#[test]
fn cx08_oracle_configures_tls_mode_require_and_tls_config() {
    let (ca_path, cert_path, key_path) = write_pem_files("oracle");
    let timeout = Duration::from_secs(5);

    let plain =
        DriverOracleTransport::new("127.0.0.1", 1521, "FREEPDB1", "scott", "tiger", timeout)
            .expect("plain oracle")
            .build_driver_config();
    assert!(!plain.is_tls_enabled());

    let tls = TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: Some(ca_path.clone()),
        client_cert_file: Some(cert_path.clone()),
        client_key_file: Some(key_path),
        source_policy: Default::default(),
    };
    let tls_cfg =
        DriverOracleTransport::new("127.0.0.1", 2484, "FREEPDB1", "scott", "tiger", timeout)
            .expect("oracle transport")
            .with_tls(Some(tls))
            .expect("with_tls")
            .build_driver_config();
    assert!(tls_cfg.is_tls_enabled());
    assert_eq!(format!("{:?}", tls_cfg.tls_mode), "Require");
    let inner = tls_cfg.tls_config.expect("tls_config populated");
    assert!(inner.verify_server);
    assert_eq!(
        inner.ca_cert_path.as_deref(),
        Some(ca_path.to_string_lossy().as_ref())
    );
    assert_eq!(
        inner.client_cert_path.as_deref(),
        Some(cert_path.to_string_lossy().as_ref())
    );

    let insecure = TlsClientOptions {
        enable: true,
        verify_peer: false,
        ca_cert_file: None,
        client_cert_file: None,
        client_key_file: None,
        source_policy: Default::default(),
    };
    let insecure_cfg =
        DriverOracleTransport::new("127.0.0.1", 2484, "FREEPDB1", "scott", "tiger", timeout)
            .expect("oracle transport")
            .with_tls(Some(insecure))
            .expect("with_tls verify_none")
            .build_driver_config();
    assert!(insecure_cfg.is_tls_enabled());
    assert_eq!(format!("{:?}", insecure_cfg.tls_mode), "Require");
    assert!(!insecure_cfg.tls_config.expect("tls_config").verify_server);

    let half = TlsClientOptions {
        enable: true,
        verify_peer: true,
        ca_cert_file: None,
        client_cert_file: Some(cert_path),
        client_key_file: None,
        source_policy: Default::default(),
    };
    assert!(
        DriverOracleTransport::new("127.0.0.1", 2484, "FREEPDB1", "scott", "tiger", timeout)
            .expect("oracle transport")
            .with_tls(Some(half))
            .is_err()
    );
}
