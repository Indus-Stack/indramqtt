//! Integration tests for connect-time SSRF DNS pinning and redirect refusal.

use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::{
    http::{header, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Router,
};
use broker_config::SsrfConf;
#[cfg(feature = "clickhouse")]
use broker_connectors::clickhouse::{
    ClickHouseSink, ClickHouseSinkConfig, HttpClickHouseTransport,
};
use broker_connectors::greptimedb::{
    GreptimeDbConfig, GreptimeDbSink, GreptimeFormat, GreptimePrecision, HttpGreptimeDbTransport,
};
use broker_connectors::http_ssrf::{
    build_probe_http_client_with_resolver, client_builder_with_resolver,
    probe_tcp_target_with_resolver, SsrfSafeResolver, DEFAULT_MAX_REDIRECTS,
};
use broker_connectors::{HttpWebhookSink, InfluxDbSink, InfluxDbSinkConfig, Sink};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use reqwest::header::HeaderMap;
use tokio::net::TcpListener;

fn ssrf_enabled_default() -> SsrfConf {
    SsrfConf {
        enable: true,
        ..Default::default()
    }
}

fn ssrf_allow_127_0_0_1_only() -> SsrfConf {
    SsrfConf {
        enable: true,
        allow_cidrs: vec!["127.0.0.1/32".to_string()],
        deny_cidrs: vec!["127.0.0.0/8".to_string()],
        deny_hosts: Vec::new(),
    }
}

async fn spawn_ok_counter(bind_ip: &str) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let state = Arc::clone(&hits);
    let handler = move || {
        let counter = Arc::clone(&state);
        async move {
            counter.fetch_add(1, Ordering::Relaxed);
            StatusCode::OK
        }
    };
    let app = Router::new()
        .route("/", get(handler.clone()).post(handler.clone()))
        .route("/hook", post(handler.clone()))
        .route("/secret", get(handler.clone()).post(handler.clone()))
        .route("/api/v2/write", post(handler.clone()))
        .route("/v1/sql", post(handler.clone()))
        .route("/v1/influxdb/api/v2/write", post(handler));
    let listener = TcpListener::bind(format!("{bind_ip}:0"))
        .await
        .expect("bind ok counter");
    let port = listener.local_addr().expect("local addr").port();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (port, hits, handle)
}

async fn spawn_redirect_server(
    bind_ip: &str,
    location: String,
) -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let state = Arc::clone(&hits);
    let make_redirect = move || {
        let loc = location.clone();
        let counter = Arc::clone(&state);
        async move {
            counter.fetch_add(1, Ordering::Relaxed);
            (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, loc)]).into_response()
        }
    };
    let app = Router::new()
        .route("/", get(make_redirect.clone()).post(make_redirect.clone()))
        .route("/hook", post(make_redirect.clone()))
        .route("/api/v2/write", post(make_redirect.clone()))
        .route("/v1/sql", post(make_redirect.clone()))
        .route("/v1/influxdb/api/v2/write", post(make_redirect));
    let listener = TcpListener::bind(format!("{bind_ip}:0"))
        .await
        .expect("bind redirect server");
    let port = listener.local_addr().expect("redirect addr").port();
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (port, hits, handle)
}

fn rebinding_resolver(ssrf: SsrfConf, rebind_ip: IpAddr) -> Arc<SsrfSafeResolver> {
    Arc::new(SsrfSafeResolver::with_lookup(
        ssrf,
        Arc::new(move |_host| Ok(vec![rebind_ip])),
    ))
}

#[tokio::test]
async fn webhook_rejects_dns_rebinding_on_send_and_probe() {
    let (port, hits, server) = spawn_ok_counter("127.0.0.1").await;
    let ssrf = ssrf_enabled_default();
    let resolver = rebinding_resolver(ssrf.clone(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    let client = client_builder_with_resolver(
        Arc::clone(&resolver),
        Some(Duration::from_secs(2)),
        DEFAULT_MAX_REDIRECTS,
    )
    .build()
    .expect("build rebinding webhook client");

    let sink = HttpWebhookSink::new(
        format!("http://rebind.webhook.test:{port}/hook"),
        HeaderMap::new(),
        client,
    )
    .with_ssrf_resolver(resolver);

    let topic = Topic::new("sensors/temp").expect("valid topic");
    let send_err = sink
        .send(&topic, &Bytes::from_static(br#"{"v":1}"#), QoS::AtMostOnce)
        .await
        .expect_err("connect-time DNS rebinding must fail webhook send");
    assert!(
        send_err.to_string().contains("SSRF") || send_err.to_string().contains("dns"),
        "unexpected send error: {send_err}"
    );
    assert_eq!(
        hits.load(Ordering::Relaxed),
        0,
        "rebound host must never be hit"
    );

    let probe_err = sink
        .probe()
        .await
        .expect_err("connect-time DNS rebinding must fail webhook probe");
    assert!(
        probe_err.contains("SSRF"),
        "unexpected probe error: {probe_err}"
    );
    assert_eq!(
        hits.load(Ordering::Relaxed),
        0,
        "rebound probe must never dial"
    );

    // Positive control: explicitly allowed loopback passes send and probe.
    let allowed = HttpWebhookSink::new_with_ssrf(
        format!("http://127.0.0.1:{port}/hook"),
        HeaderMap::new(),
        &ssrf_allow_127_0_0_1_only(),
        Duration::from_secs(2),
    )
    .expect("build allowed webhook");
    allowed
        .probe()
        .await
        .expect("allowed webhook probe succeeds");
    allowed
        .send(&topic, &Bytes::from_static(br#"{"v":2}"#), QoS::AtMostOnce)
        .await
        .expect("allowed webhook send succeeds");
    assert_eq!(hits.load(Ordering::Relaxed), 1);

    server.abort();
}

#[tokio::test]
async fn webhook_rejects_redirect_to_blocked_ip() {
    let (trap_port, trap_hits, trap_server) = spawn_ok_counter("127.0.0.2").await;
    let (redir_port, redir_hits, redir_server) =
        spawn_redirect_server("127.0.0.1", format!("http://127.0.0.2:{trap_port}/secret")).await;

    let sink = HttpWebhookSink::new_with_ssrf(
        format!("http://127.0.0.1:{redir_port}/hook"),
        HeaderMap::new(),
        &ssrf_allow_127_0_0_1_only(),
        Duration::from_secs(2),
    )
    .expect("build webhook sink");

    let topic = Topic::new("devices/1").expect("valid topic");
    let err = sink
        .send(
            &topic,
            &Bytes::from_static(br#"{"ok":true}"#),
            QoS::AtMostOnce,
        )
        .await
        .expect_err("redirect to blocked 127.0.0.2 must be refused");
    assert!(
        err.to_string().contains("SSRF") || err.to_string().contains("redirect"),
        "unexpected redirect error: {err}"
    );
    assert!(
        redir_hits.load(Ordering::Relaxed) > 0,
        "redirect server must have been reached"
    );
    assert_eq!(
        trap_hits.load(Ordering::Relaxed),
        0,
        "blocked redirect target must receive zero requests"
    );

    // Redirects remain forbidden even when ssrf.enable is false (Policy::none parity).
    let no_ssrf = SsrfConf {
        enable: false,
        ..SsrfConf::default()
    };
    let no_ssrf_sink = HttpWebhookSink::new_with_ssrf(
        format!("http://127.0.0.1:{redir_port}/hook"),
        HeaderMap::new(),
        &no_ssrf,
        Duration::from_secs(2),
    )
    .expect("build default-ssrf webhook sink");
    let before = redir_hits.load(Ordering::Relaxed);
    assert!(
        no_ssrf_sink
            .send(
                &topic,
                &Bytes::from_static(br#"{"ok":true}"#),
                QoS::AtMostOnce,
            )
            .await
            .is_err(),
        "webhook must not follow redirects even when ssrf.enable is false"
    );
    assert!(
        redir_hits.load(Ordering::Relaxed) > before,
        "default-ssrf webhook must reach redirect endpoint"
    );
    assert_eq!(
        trap_hits.load(Ordering::Relaxed),
        0,
        "default-ssrf webhook must never follow redirect to trap"
    );

    redir_server.abort();
    trap_server.abort();
}

#[tokio::test]
async fn influxdb_rejects_dns_rebinding_and_blocked_redirect() {
    let (trap_port, trap_hits, trap_server) = spawn_ok_counter("127.0.0.2").await;
    let (ok_port, ok_hits, ok_server) = spawn_ok_counter("127.0.0.1").await;
    let (redir_port, redir_hits, redir_server) = spawn_redirect_server(
        "127.0.0.1",
        format!("http://127.0.0.2:{trap_port}/api/v2/write"),
    )
    .await;
    let topic = Topic::new("metrics/cpu").expect("valid topic");
    let payload = Bytes::from_static(br#"{"value":42}"#);

    // 1. Connect-time DNS rebinding refusal.
    let ssrf = ssrf_enabled_default();
    let resolver = rebinding_resolver(ssrf.clone(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    let client = client_builder_with_resolver(
        resolver,
        Some(Duration::from_secs(2)),
        DEFAULT_MAX_REDIRECTS,
    )
    .build()
    .expect("build influx client");
    let rebind_cfg = InfluxDbSinkConfig {
        endpoint: format!("http://rebind.influx.test:{ok_port}"),
        bucket: "b".to_string(),
        org: "o".to_string(),
        token: "t".to_string(),
        measurement_template: "cpu".to_string(),
        precision: "ms".to_string(),
        batch_size: 1,
        batch_timeout_ms: 0,
        request_timeout_ms: Some(2000),
    };
    let rebind_sink =
        InfluxDbSink::with_client_and_ssrf(rebind_cfg, client, ssrf).expect("build rebind sink");
    assert!(
        rebind_sink
            .send(&topic, &payload, QoS::AtMostOnce)
            .await
            .is_err(),
        "rebound InfluxDB write must fail"
    );
    assert_eq!(ok_hits.load(Ordering::Relaxed), 0);

    // 2. Redirect to blocked IP refusal.
    let redir_cfg = InfluxDbSinkConfig {
        endpoint: format!("http://127.0.0.1:{redir_port}"),
        bucket: "b".to_string(),
        org: "o".to_string(),
        token: "t".to_string(),
        measurement_template: "cpu".to_string(),
        precision: "ms".to_string(),
        batch_size: 1,
        batch_timeout_ms: 0,
        request_timeout_ms: Some(2000),
    };
    let redir_sink = InfluxDbSink::new_with_ssrf(redir_cfg, &ssrf_allow_127_0_0_1_only())
        .expect("build redirect influx sink");
    assert!(
        redir_sink
            .send(&topic, &payload, QoS::AtMostOnce)
            .await
            .is_err(),
        "InfluxDB redirect to blocked IP must fail"
    );
    assert!(redir_hits.load(Ordering::Relaxed) > 0);
    assert_eq!(trap_hits.load(Ordering::Relaxed), 0);

    // 3. Positive control: explicitly allowed target succeeds.
    let allow_cfg = InfluxDbSinkConfig {
        endpoint: format!("http://127.0.0.1:{ok_port}"),
        bucket: "b".to_string(),
        org: "o".to_string(),
        token: "t".to_string(),
        measurement_template: "cpu".to_string(),
        precision: "ms".to_string(),
        batch_size: 1,
        batch_timeout_ms: 0,
        request_timeout_ms: Some(2000),
    };
    let allow_sink = InfluxDbSink::new_with_ssrf(allow_cfg, &ssrf_allow_127_0_0_1_only())
        .expect("build allowed influx sink");
    allow_sink
        .send(&topic, &payload, QoS::AtMostOnce)
        .await
        .expect("allowed InfluxDB write succeeds");
    assert_eq!(ok_hits.load(Ordering::Relaxed), 1);

    redir_server.abort();
    ok_server.abort();
    trap_server.abort();
}

#[tokio::test]
async fn greptimedb_rejects_dns_rebinding_and_blocked_redirect() {
    let (trap_port, trap_hits, trap_server) = spawn_ok_counter("127.0.0.2").await;
    let (ok_port, ok_hits, ok_server) = spawn_ok_counter("127.0.0.1").await;
    let (redir_port, redir_hits, redir_server) =
        spawn_redirect_server("127.0.0.1", format!("http://127.0.0.2:{trap_port}/v1/sql")).await;
    let topic = Topic::new("metrics/gt").expect("valid topic");
    let payload = Bytes::from_static(br#"{"v":7}"#);

    let make_cfg = |endpoint: String| GreptimeDbConfig {
        endpoint,
        database: "public".to_string(),
        auth: None,
        format: GreptimeFormat::SqlInsert,
        table_template: "telemetry".to_string(),
        timestamp_precision: GreptimePrecision::Millisecond,
        batch_size: Some(1),
        buffer_capacity: Some(16),
        timeout_ms: Some(2000),
        collision_seq_column: None,
    };

    // 1. Connect-time DNS rebinding refusal.
    let ssrf = ssrf_enabled_default();
    let resolver = rebinding_resolver(ssrf.clone(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    let client = client_builder_with_resolver(
        resolver,
        Some(Duration::from_secs(2)),
        DEFAULT_MAX_REDIRECTS,
    )
    .build()
    .expect("build greptime client");
    let rebind_cfg = make_cfg(format!("http://rebind.greptime.test:{ok_port}"));
    let rebind_transport = Arc::new(HttpGreptimeDbTransport::with_client_and_ssrf(
        &rebind_cfg,
        client,
        ssrf,
    ));
    let rebind_sink = GreptimeDbSink::new(rebind_cfg, rebind_transport).expect("build sink");
    assert!(
        rebind_sink
            .send(&topic, &payload, QoS::AtMostOnce)
            .await
            .is_err(),
        "rebound GreptimeDB write must fail"
    );
    assert_eq!(ok_hits.load(Ordering::Relaxed), 0);

    // 2. Redirect to blocked IP refusal.
    let redir_cfg = make_cfg(format!("http://127.0.0.1:{redir_port}"));
    let redir_transport = Arc::new(
        HttpGreptimeDbTransport::new_with_ssrf(&redir_cfg, &ssrf_allow_127_0_0_1_only())
            .expect("build redirect greptime transport"),
    );
    let redir_sink = GreptimeDbSink::new(redir_cfg, redir_transport).expect("build redirect sink");
    assert!(
        redir_sink
            .send(&topic, &payload, QoS::AtMostOnce)
            .await
            .is_err(),
        "GreptimeDB redirect to blocked IP must fail"
    );
    assert!(redir_hits.load(Ordering::Relaxed) > 0);
    assert_eq!(trap_hits.load(Ordering::Relaxed), 0);

    // 3. Positive control: explicitly allowed target succeeds.
    let allow_cfg = make_cfg(format!("http://127.0.0.1:{ok_port}"));
    let allow_transport = Arc::new(
        HttpGreptimeDbTransport::new_with_ssrf(&allow_cfg, &ssrf_allow_127_0_0_1_only())
            .expect("build allow greptime transport"),
    );
    let allow_sink = GreptimeDbSink::new(allow_cfg, allow_transport).expect("build allow sink");
    allow_sink
        .send(&topic, &payload, QoS::AtMostOnce)
        .await
        .expect("allowed GreptimeDB write succeeds");
    assert_eq!(ok_hits.load(Ordering::Relaxed), 1);

    redir_server.abort();
    ok_server.abort();
    trap_server.abort();
}

#[cfg(feature = "clickhouse")]
#[tokio::test]
async fn clickhouse_rejects_dns_rebinding_and_blocked_redirect() {
    let (trap_port, trap_hits, trap_server) = spawn_ok_counter("127.0.0.2").await;
    let (ok_port, ok_hits, ok_server) = spawn_ok_counter("127.0.0.1").await;
    let (redir_port, redir_hits, redir_server) =
        spawn_redirect_server("127.0.0.1", format!("http://127.0.0.2:{trap_port}/")).await;
    let topic = Topic::new("metrics/ch").expect("valid topic");
    let payload = Bytes::from_static(br#"{"v":9}"#);

    let make_cfg = |endpoint: String| ClickHouseSinkConfig {
        endpoint,
        database: "default".to_string(),
        table: "events".to_string(),
        format: "JSONEachRow".to_string(),
        batch_size: 1,
        batch_timeout_ms: 0,
        username: "default".to_string(),
        password: String::new(),
        request_timeout_ms: Some(2000),
    };

    // 1. Connect-time DNS rebinding refusal.
    let ssrf = ssrf_enabled_default();
    let resolver = rebinding_resolver(ssrf.clone(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    let client = client_builder_with_resolver(
        resolver,
        Some(Duration::from_secs(2)),
        DEFAULT_MAX_REDIRECTS,
    )
    .build()
    .expect("build clickhouse client");
    let rebind_cfg = make_cfg(format!("http://rebind.clickhouse.test:{ok_port}"));
    let rebind_transport = Arc::new(
        HttpClickHouseTransport::with_client_and_ssrf(&rebind_cfg, client, ssrf)
            .expect("build rebind transport"),
    );
    let rebind_sink = ClickHouseSink::new(rebind_cfg, rebind_transport).expect("build sink");
    assert!(
        rebind_sink
            .send(&topic, &payload, QoS::AtMostOnce)
            .await
            .is_err(),
        "rebound ClickHouse write must fail"
    );
    assert_eq!(ok_hits.load(Ordering::Relaxed), 0);

    // 2. Redirect to blocked IP refusal.
    let redir_cfg = make_cfg(format!("http://127.0.0.1:{redir_port}"));
    let redir_transport = Arc::new(
        HttpClickHouseTransport::new_with_ssrf(&redir_cfg, &ssrf_allow_127_0_0_1_only())
            .expect("build redir transport"),
    );
    let redir_sink = ClickHouseSink::new(redir_cfg, redir_transport).expect("build redir sink");
    assert!(
        redir_sink
            .send(&topic, &payload, QoS::AtMostOnce)
            .await
            .is_err(),
        "ClickHouse redirect to blocked IP must fail"
    );
    assert!(redir_hits.load(Ordering::Relaxed) > 0);
    assert_eq!(trap_hits.load(Ordering::Relaxed), 0);

    // 3. Positive control: explicitly allowed target succeeds.
    let allow_cfg = make_cfg(format!("http://127.0.0.1:{ok_port}"));
    let allow_transport = Arc::new(
        HttpClickHouseTransport::new_with_ssrf(&allow_cfg, &ssrf_allow_127_0_0_1_only())
            .expect("build allow transport"),
    );
    let allow_sink = ClickHouseSink::new(allow_cfg, allow_transport).expect("build allow sink");
    allow_sink
        .send(&topic, &payload, QoS::AtMostOnce)
        .await
        .expect("allowed ClickHouse write succeeds");
    assert_eq!(ok_hits.load(Ordering::Relaxed), 1);

    redir_server.abort();
    ok_server.abort();
    trap_server.abort();
}

#[tokio::test]
async fn probe_http_and_tcp_reject_dns_rebinding_redirects_and_empty_dns() {
    let (trap_port, trap_hits, trap_server) = spawn_ok_counter("127.0.0.2").await;
    let (ok_port, ok_hits, ok_server) = spawn_ok_counter("127.0.0.1").await;
    let (redir_port, redir_hits, redir_server) =
        spawn_redirect_server("127.0.0.1", format!("http://127.0.0.2:{trap_port}/secret")).await;

    // 1. Connect-time DNS rebinding refusal on probe HTTP client.
    let rebind_res = rebinding_resolver(ssrf_enabled_default(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    let probe_client = build_probe_http_client_with_resolver(Arc::clone(&rebind_res))
        .expect("build rebind probe client");
    let err = probe_client
        .get(format!("http://rebind.probe.test:{ok_port}/"))
        .send()
        .await
        .expect_err("rebound probe HTTP request must fail");
    assert!(
        err.to_string().contains("SSRF") || err.to_string().contains("dns") || err.is_connect(),
        "unexpected probe rebind error: {err}"
    );
    assert_eq!(ok_hits.load(Ordering::Relaxed), 0);

    // 2. Connect-time DNS rebinding refusal on TCP probe helper.
    let tcp_err = probe_tcp_target_with_resolver(
        &format!("http://rebind.probe.test:{ok_port}/"),
        Duration::from_secs(2),
        &rebind_res,
    )
    .await
    .expect_err("rebound TCP probe must fail");
    assert!(
        tcp_err.contains("SSRF"),
        "unexpected tcp probe error: {tcp_err}"
    );

    // 3. Redirect to blocked IP refusal on probe HTTP client.
    let allow_probe =
        broker_connectors::http_ssrf::build_probe_http_client(&ssrf_allow_127_0_0_1_only())
            .expect("build allow probe client");
    let redir_err = allow_probe
        .get(format!("http://127.0.0.1:{redir_port}/"))
        .send()
        .await
        .expect_err("probe redirect to blocked 127.0.0.2 must error");
    let redir_chain = broker_connectors::http_ssrf::error_chain(&redir_err);
    assert!(
        redir_chain.contains("SSRF policy denied") && redir_chain.contains("127.0.0.2"),
        "unexpected probe redirect error: {redir_chain}"
    );
    assert!(redir_hits.load(Ordering::Relaxed) > 0);
    assert_eq!(trap_hits.load(Ordering::Relaxed), 0);

    // 4. Empty DNS resolution fails closed.
    let empty_res = Arc::new(SsrfSafeResolver::with_lookup(
        ssrf_enabled_default(),
        Arc::new(|_host| Ok(Vec::new())),
    ));
    let empty_err = probe_tcp_target_with_resolver(
        "http://empty.probe.test:80/",
        Duration::from_secs(2),
        &empty_res,
    )
    .await
    .expect_err("empty DNS answer must fail closed");
    assert!(
        empty_err.contains("no addresses"),
        "unexpected empty DNS error: {empty_err}"
    );

    // 5. Link-local metadata denied on probe even when ssrf.enable is false.
    let metadata_res = Arc::new(
        SsrfSafeResolver::with_lookup(
            SsrfConf {
                enable: false,
                ..SsrfConf::default()
            },
            Arc::new(|_host| Ok(vec![IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254))])),
        )
        .with_metadata_guard(true),
    );
    let meta_err = probe_tcp_target_with_resolver(
        "http://meta.probe.test:80/",
        Duration::from_secs(2),
        &metadata_res,
    )
    .await
    .expect_err("link-local metadata must be denied on probe");
    assert!(
        meta_err.contains("link-local metadata"),
        "unexpected metadata error: {meta_err}"
    );

    redir_server.abort();
    ok_server.abort();
    trap_server.abort();
}

#[tokio::test]
async fn redirect_to_hostname_enforces_async_connect_time_dns_pinning() {
    let (trap_port, trap_hits, trap_server) = spawn_ok_counter("127.0.0.2").await;
    let (redir_port, redir_hits, redir_server) = spawn_redirect_server(
        "127.0.0.1",
        format!("http://blocked.redir.test:{trap_port}/secret"),
    )
    .await;

    let resolver = Arc::new(SsrfSafeResolver::with_lookup(
        ssrf_allow_127_0_0_1_only(),
        Arc::new(|host| match host {
            "blocked.redir.test" => Ok(vec![IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))]),
            _ => Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]),
        }),
    ));
    let client = client_builder_with_resolver(
        resolver,
        Some(Duration::from_secs(2)),
        DEFAULT_MAX_REDIRECTS,
    )
    .build()
    .expect("build async redirect client");

    let err = client
        .get(format!("http://127.0.0.1:{redir_port}/"))
        .send()
        .await
        .expect_err("redirect to hostname resolving to 127.0.0.2 must fail");
    let chain = broker_connectors::http_ssrf::error_chain(&err);
    assert!(
        chain.contains("SSRF policy denied") && chain.contains("127.0.0.2"),
        "expected async SsrfSafeResolver denial, got: {chain}"
    );
    assert!(
        redir_hits.load(Ordering::Relaxed) > 0,
        "redirect hop must have been requested"
    );
    assert_eq!(
        trap_hits.load(Ordering::Relaxed),
        0,
        "blocked redirect target must never be dialed"
    );

    redir_server.abort();
    trap_server.abort();
}
