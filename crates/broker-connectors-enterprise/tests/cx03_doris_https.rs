//! CX-03 integration tests: Apache Doris HTTPS scheme preservation and
//! HTTPS -> HTTP 307 redirect downgrade refusal.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use broker_connectors::ConnectorError;
use broker_connectors_enterprise::doris::{
    DorisAuth, DorisFormat, DorisHeaders, DorisSinkConfig, DorisTransport, HttpDorisTransport,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

fn doris_config(fe_host: &str, http_port: u16, use_tls: bool) -> DorisSinkConfig {
    DorisSinkConfig {
        fe_host: fe_host.to_string(),
        http_port,
        use_tls,
        database: "telemetry".to_string(),
        table_template: "events".to_string(),
        auth: DorisAuth {
            username: "root".to_string(),
            password: "secret-password".to_string(),
        },
        format: DorisFormat::Json,
        jsonpaths: None,
        strip_outer_array: true,
        max_filter_ratio: None,
        batch_size: Some(1),
        batch_bytes: Some(4_194_304),
        linger_ms: Some(10),
        max_retries: Some(0),
        initial_backoff_ms: Some(10),
        max_backoff_ms: Some(50),
        timeout_ms: Some(5_000),
    }
}

struct LocalTlsPki {
    ca_pem: String,
    acceptor: TlsAcceptor,
}

fn build_local_tls_pki() -> LocalTlsPki {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let ca_key = rcgen::KeyPair::generate().expect("generate CA key");
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("CA params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "cx03-test-ca");
    let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign CA");

    let srv_key = rcgen::KeyPair::generate().expect("generate server key");
    let mut srv_params =
        rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("server params");
    srv_params
        .subject_alt_names
        .push(rcgen::SanType::IpAddress(std::net::IpAddr::V4(
            std::net::Ipv4Addr::LOCALHOST,
        )));
    let srv_cert = srv_params
        .signed_by(&srv_key, &ca_cert, &ca_key)
        .expect("sign server cert");

    let cert_chain = vec![CertificateDer::from(srv_cert.der().to_vec())];
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(srv_key.serialize_der()));
    let server_cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(cert_chain, key_der)
        .expect("build server TLS config");

    LocalTlsPki {
        ca_pem: ca_cert.pem(),
        acceptor: TlsAcceptor::from(Arc::new(server_cfg)),
    }
}

fn tls_reqwest_client(ca_pem: &str) -> reqwest::Client {
    let cert = reqwest::Certificate::from_pem(ca_pem.as_bytes()).expect("parse CA PEM");
    reqwest::Client::builder()
        .add_root_certificate(cert)
        .http1_only()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("build reqwest TLS client")
}

#[test]
fn cx03_doris_https_url_construction() {
    let client = reqwest::Client::new();

    let https_8030 = doris_config("doris.corp", 8030, true);
    let transport = HttpDorisTransport::new(&https_8030, client.clone()).expect("build transport");
    assert_eq!(transport.base_url(), "https://doris.corp:8030");
    assert_eq!(
        https_8030.load_url("events"),
        "https://doris.corp:8030/api/telemetry/events/_stream_load"
    );
    assert_eq!(
        doris_config("doris.corp", 8030, false).load_url("events"),
        "http://doris.corp:8030/api/telemetry/events/_stream_load"
    );

    let https_443 = doris_config("doris.corp", 443, true);
    let transport = HttpDorisTransport::new(&https_443, client.clone()).expect("build transport");
    assert_eq!(transport.base_url(), "https://doris.corp:443");

    let http_8030 = doris_config("doris.corp", 8030, false);
    let transport = HttpDorisTransport::new(&http_8030, client).expect("build transport");
    assert_eq!(transport.base_url(), "http://doris.corp:8030");

    // Deserializing without `use_tls` defaults to false.
    let decoded: DorisSinkConfig = serde_json::from_value(serde_json::json!({
        "fe_host": "doris.corp",
        "database": "telemetry",
        "table_template": "events",
        "auth": {"username": "root", "password": ""}
    }))
    .expect("deserialize DorisSinkConfig");
    assert!(!decoded.use_tls);
    assert_eq!(decoded.http_port, 8030);
}

#[tokio::test]
async fn cx03_doris_https_307_redirect_to_http_fails_closed_without_cleartext_auth() {
    let pki = build_local_tls_pki();

    // Plaintext BE listener: must NEVER receive a connection or Authorization header.
    let be_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind plaintext BE");
    let be_port = be_listener.local_addr().expect("BE addr").port();
    let cleartext_hits = Arc::new(AtomicUsize::new(0));
    let cleartext_hits_bg = Arc::clone(&cleartext_hits);
    let be_task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = be_listener.accept().await {
            cleartext_hits_bg.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
        }
    });

    // HTTPS FE listener: responds 307 pointing to cleartext http:// BE.
    let fe_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTPS FE");
    let fe_port = fe_listener.local_addr().expect("FE addr").port();
    let fe_acceptor = pki.acceptor.clone();
    let fe_task = tokio::spawn(async move {
        let (tcp, _) = fe_listener.accept().await.expect("accept FE");
        let mut tls = fe_acceptor.accept(tcp).await.expect("TLS handshake FE");
        let mut buf = [0u8; 4096];
        let _ = tls.read(&mut buf).await;
        let resp = format!(
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:{be_port}/api/telemetry/events/_stream_load\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        tls.write_all(resp.as_bytes()).await.expect("write 307");
        tls.flush().await.expect("flush 307");
        let _ = tls.shutdown().await;
    });

    let cfg = doris_config("127.0.0.1", fe_port, true);
    let transport = HttpDorisTransport::new(&cfg, tls_reqwest_client(&pki.ca_pem))
        .expect("build HTTPS transport");
    let headers = DorisHeaders {
        format: "json".to_string(),
        strip_outer_array: true,
        label: "cx03-downgrade-test".to_string(),
        jsonpaths: None,
        max_filter_ratio: None,
    };

    let err = transport
        .stream_load("telemetry", "events", br#"[{"k":1}]"#, &headers, &cfg.auth)
        .await
        .expect_err("HTTPS -> HTTP 307 redirect must fail closed");

    match err {
        ConnectorError::Dispatch(msg) => {
            assert!(
                msg.contains("refusing HTTPS to HTTP redirect downgrade"),
                "unexpected error message: {msg}"
            );
        }
        other => panic!("expected ConnectorError::Dispatch, got {other:?}"),
    }
    assert_eq!(transport.redirects_followed(), 0);
    // Give any stray connection attempt a brief window, then confirm zero hits.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        cleartext_hits.load(Ordering::SeqCst),
        0,
        "cleartext HTTP backend must not receive any request or Authorization header"
    );

    fe_task.abort();
    be_task.abort();
}

#[tokio::test]
async fn cx03_doris_https_307_redirect_to_https_preserves_auth() {
    let pki = build_local_tls_pki();

    // HTTPS BE listener: verifies Authorization header and returns Success.
    let be_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTPS BE");
    let be_port = be_listener.local_addr().expect("BE addr").port();
    let be_acceptor = pki.acceptor.clone();
    let be_task = tokio::spawn(async move {
        let (tcp, _) = be_listener.accept().await.expect("accept BE");
        let mut tls = be_acceptor.accept(tcp).await.expect("TLS handshake BE");
        let mut buf = [0u8; 4096];
        let n = tls.read(&mut buf).await.expect("read BE request");
        let req_text = String::from_utf8_lossy(&buf[..n]).to_string();
        assert!(
            req_text
                .to_ascii_lowercase()
                .contains("authorization: basic "),
            "expected Authorization: Basic on HTTPS BE hop, got: {req_text}"
        );
        let body = r#"{"Status":"Success","NumberLoadedRows":1}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        tls.write_all(resp.as_bytes()).await.expect("write BE 200");
        tls.flush().await.expect("flush BE 200");
        let _ = tls.shutdown().await;
    });

    // HTTPS FE listener: responds 307 pointing to HTTPS BE.
    let fe_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind HTTPS FE");
    let fe_port = fe_listener.local_addr().expect("FE addr").port();
    let fe_acceptor = pki.acceptor.clone();
    let fe_task = tokio::spawn(async move {
        let (tcp, _) = fe_listener.accept().await.expect("accept FE");
        let mut tls = fe_acceptor.accept(tcp).await.expect("TLS handshake FE");
        let mut buf = [0u8; 4096];
        let _ = tls.read(&mut buf).await;
        let resp = format!(
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: https://127.0.0.1:{be_port}/api/telemetry/events/_stream_load\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        tls.write_all(resp.as_bytes()).await.expect("write FE 307");
        tls.flush().await.expect("flush FE 307");
        let _ = tls.shutdown().await;
    });

    let cfg = doris_config("127.0.0.1", fe_port, true);
    let transport = HttpDorisTransport::new(&cfg, tls_reqwest_client(&pki.ca_pem))
        .expect("build HTTPS transport");
    let headers = DorisHeaders {
        format: "json".to_string(),
        strip_outer_array: true,
        label: "cx03-https-ok".to_string(),
        jsonpaths: None,
        max_filter_ratio: None,
    };

    let result = transport
        .stream_load("telemetry", "events", br#"[{"k":1}]"#, &headers, &cfg.auth)
        .await
        .expect("HTTPS -> HTTPS 307 redirect succeeds");
    assert_eq!(result.status, "Success");
    assert_eq!(transport.redirects_followed(), 1);

    fe_task.await.expect("FE task clean");
    be_task.await.expect("BE task clean");
}
