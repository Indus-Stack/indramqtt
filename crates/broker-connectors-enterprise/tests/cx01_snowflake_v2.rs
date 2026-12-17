use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{post, put};
use axum::Router;
use broker_connectors::ConnectorError;
use broker_connectors_enterprise::snowflake::{
    build_jwt_assertion, HttpSnowflakeTransport, SnowflakeRowItem, SnowflakeSinkConfig,
    SnowflakeTransport,
};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct RecordedPut {
    db: String,
    schema: String,
    pipe: String,
    channel: String,
    role: Option<String>,
    token_type: Option<String>,
}

#[derive(Debug, Clone)]
struct RecordedPost {
    continuation_token: String,
    offset_token: String,
    content_type: Option<String>,
    token_type: Option<String>,
    auth: String,
    ndjson_lines: Vec<serde_json::Value>,
}

struct LoopbackState {
    public_pem: String,
    puts: Mutex<Vec<RecordedPut>>,
    posts: Mutex<Vec<RecordedPost>>,
    next_cont_seq: AtomicUsize,
    fail_next_post_400: AtomicBool,
    force_post_status: Mutex<Option<u16>>,
}

fn verify_bearer(headers: &HeaderMap, public_pem: &str) -> Result<String, StatusCode> {
    let auth = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let jwt = auth
        .strip_prefix("Bearer ")
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let key = jsonwebtoken::DecodingKey::from_rsa_pem(public_pem.as_bytes())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::RS256);
    validation.validate_exp = false;
    validation.set_required_spec_claims(&["iss", "sub", "exp"]);
    #[derive(serde::Deserialize)]
    struct Claims {
        iss: String,
        sub: String,
    }
    let decoded = jsonwebtoken::decode::<Claims>(jwt, &key, &validation)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;
    if decoded.claims.iss != "XY12345.US-EAST-1.INDRA_LOADER"
        || decoded.claims.sub != decoded.claims.iss
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(auth.to_string())
}

async fn handle_open_channel(
    State(state): State<Arc<LoopbackState>>,
    Path((db, schema, pipe, channel)): Path<(String, String, String, String)>,
    headers: HeaderMap,
) -> Result<(StatusCode, String), StatusCode> {
    verify_bearer(&headers, &state.public_pem)?;
    let token_type = headers
        .get("x-snowflake-authorization-token-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if token_type.as_deref() != Some("KEYPAIR_JWT") {
        return Err(StatusCode::BAD_REQUEST);
    }
    let role = headers
        .get("x-snowflake-role")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    state.puts.lock().unwrap().push(RecordedPut {
        db,
        schema,
        pipe,
        channel,
        role,
        token_type,
    });
    let seq = state.next_cont_seq.fetch_add(1, Ordering::SeqCst) + 1;
    Ok((
        StatusCode::OK,
        format!(r#"{{"next_continuation_token":"cont-{seq}"}}"#),
    ))
}

async fn handle_insert_rows(
    State(state): State<Arc<LoopbackState>>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<(StatusCode, String), StatusCode> {
    if let Some(forced) = *state.force_post_status.lock().unwrap() {
        return Err(StatusCode::from_u16(forced).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR));
    }
    let auth = verify_bearer(&headers, &state.public_pem)?;
    if state.fail_next_post_400.swap(false, Ordering::SeqCst) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let token_type = headers
        .get("x-snowflake-authorization-token-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let content_type = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let text = std::str::from_utf8(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let mut ndjson_lines = Vec::new();
    for line in text.lines() {
        if !line.trim().is_empty() {
            let val: serde_json::Value =
                serde_json::from_str(line).map_err(|_| StatusCode::BAD_REQUEST)?;
            ndjson_lines.push(val);
        }
    }
    state.posts.lock().unwrap().push(RecordedPost {
        continuation_token: query.get("continuationToken").cloned().unwrap_or_default(),
        offset_token: query.get("offsetToken").cloned().unwrap_or_default(),
        content_type,
        token_type,
        auth,
        ndjson_lines,
    });
    let seq = state.next_cont_seq.fetch_add(1, Ordering::SeqCst) + 1;
    Ok((
        StatusCode::OK,
        format!(r#"{{"next_continuation_token":"cont-{seq}"}}"#),
    ))
}

async fn spawn_loopback(
    public_pem: String,
) -> (String, Arc<LoopbackState>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(LoopbackState {
        public_pem,
        puts: Mutex::new(Vec::new()),
        posts: Mutex::new(Vec::new()),
        next_cont_seq: AtomicUsize::new(0),
        fail_next_post_400: AtomicBool::new(false),
        force_post_status: Mutex::new(None),
    });
    let app = Router::new()
        .route(
            "/v2/streaming/databases/:db/schemas/:schema/pipes/:pipe/channels/:channel",
            put(handle_open_channel),
        )
        .route(
            "/v2/streaming/data/databases/:db/schemas/:schema/pipes/:pipe/channels/:channel/rows",
            post(handle_insert_rows),
        )
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });
    (format!("http://{addr}"), state, handle)
}

fn generate_rsa_pems() -> (String, String) {
    let priv_out = std::process::Command::new("openssl")
        .args([
            "genpkey",
            "-algorithm",
            "RSA",
            "-pkeyopt",
            "rsa_keygen_bits:2048",
        ])
        .output()
        .expect("openssl genpkey");
    assert!(priv_out.status.success(), "openssl genpkey failed");
    let priv_pem = String::from_utf8(priv_out.stdout).expect("utf8 priv");
    let mut child = std::process::Command::new("openssl")
        .args(["pkey", "-pubout"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("openssl pkey");
    {
        use std::io::Write;
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(priv_pem.as_bytes())
            .unwrap();
    }
    let pub_out = child.wait_with_output().expect("wait pub");
    assert!(pub_out.status.success(), "openssl pkey -pubout failed");
    let pub_pem = String::from_utf8(pub_out.stdout).expect("utf8 pub");
    (priv_pem, pub_pem)
}

fn base_config(endpoint: String, private_pem: String) -> SnowflakeSinkConfig {
    SnowflakeSinkConfig {
        account: "xy12345.us-east-1".to_string(),
        user: "indra_loader".to_string(),
        database: "IOT".to_string(),
        schema: "PUBLIC".to_string(),
        pipe: "EVENTS_PIPE".to_string(),
        table_template: "EVENTS_PIPE".to_string(),
        private_key_pem: private_pem,
        jwt: None,
        endpoint: Some(endpoint),
        role: Some("LOADER".to_string()),
        channel: "indra-sf-1".to_string(),
        column_mappings: HashMap::new(),
        batch_size: Some(1),
        batch_bytes: Some(4_194_304),
        linger_ms: Some(0),
        max_retries: Some(3),
        initial_backoff_ms: Some(10),
        max_backoff_ms: Some(50),
        timeout_ms: Some(5_000),
    }
}

#[tokio::test]
async fn cx01_v2_wire_protocol_put_open_ndjson_post_and_token_progression() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (priv_pem, pub_pem) = generate_rsa_pems();
    let (endpoint, state, server) = spawn_loopback(pub_pem).await;
    let config = base_config(endpoint, priv_pem.clone());
    let transport = HttpSnowflakeTransport::new(&config, reqwest::Client::new()).unwrap();
    let jwt = build_jwt_assertion(&config.account, &config.user, &priv_pem, 1_700_000_000).unwrap();

    transport
        .insert_rows(
            "EVENTS_PIPE",
            vec![
                SnowflakeRowItem {
                    fields: vec![("TEMP".to_string(), serde_json::json!(21.5))],
                },
                SnowflakeRowItem {
                    fields: vec![("TEMP".to_string(), serde_json::json!(22.0))],
                },
            ],
            &jwt,
        )
        .await
        .expect("batch 1");

    transport
        .insert_rows(
            "EVENTS_PIPE",
            vec![SnowflakeRowItem {
                fields: vec![("TEMP".to_string(), serde_json::json!(23.0))],
            }],
            &jwt,
        )
        .await
        .expect("batch 2");

    let puts = state.puts.lock().unwrap();
    assert_eq!(puts.len(), 1, "channel opened once before first insert");
    assert_eq!(puts[0].db, "IOT");
    assert_eq!(puts[0].schema, "PUBLIC");
    assert_eq!(puts[0].pipe, "EVENTS_PIPE");
    assert_eq!(puts[0].channel, "indra-sf-1");
    assert_eq!(puts[0].role.as_deref(), Some("LOADER"));
    assert_eq!(puts[0].token_type.as_deref(), Some("KEYPAIR_JWT"));

    let posts = state.posts.lock().unwrap();
    assert_eq!(posts.len(), 2);
    assert_eq!(posts[0].continuation_token, "cont-1");
    assert_eq!(posts[0].offset_token, "1");
    assert_eq!(
        posts[0].content_type.as_deref(),
        Some("application/x-ndjson")
    );
    assert_eq!(posts[0].token_type.as_deref(), Some("KEYPAIR_JWT"));
    assert_eq!(posts[0].ndjson_lines.len(), 2);
    assert_eq!(posts[0].ndjson_lines[0]["TEMP"], 21.5);
    assert_eq!(posts[0].ndjson_lines[1]["TEMP"], 22.0);

    assert_eq!(posts[1].continuation_token, "cont-2");
    assert_eq!(posts[1].offset_token, "2");
    assert_eq!(posts[1].ndjson_lines.len(), 1);
    assert_eq!(posts[1].ndjson_lines[0]["TEMP"], 23.0);

    server.abort();
}

#[tokio::test]
async fn cx01_v2_reopens_once_on_400_and_retries() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (priv_pem, pub_pem) = generate_rsa_pems();
    let (endpoint, state, server) = spawn_loopback(pub_pem).await;
    let config = base_config(endpoint, priv_pem.clone());
    let transport = HttpSnowflakeTransport::new(&config, reqwest::Client::new()).unwrap();
    let jwt = build_jwt_assertion(&config.account, &config.user, &priv_pem, 1_700_000_000).unwrap();

    state.fail_next_post_400.store(true, Ordering::SeqCst);
    transport
        .insert_rows(
            "EVENTS_PIPE",
            vec![SnowflakeRowItem {
                fields: vec![("V".to_string(), serde_json::json!(1))],
            }],
            &jwt,
        )
        .await
        .expect("reopen retry succeeds");

    let puts = state.puts.lock().unwrap();
    assert_eq!(puts.len(), 2, "initial open + single reopen on 400");
    let posts = state.posts.lock().unwrap();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0].continuation_token, "cont-2");
    assert_eq!(posts[0].offset_token, "1");
    server.abort();
}

#[tokio::test]
async fn cx01_v2_jwt_validation_and_error_classification() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (priv_pem, pub_pem) = generate_rsa_pems();
    let (endpoint, state, server) = spawn_loopback(pub_pem).await;
    let jwt = build_jwt_assertion(
        "xy12345.us-east-1",
        "indra_loader",
        &priv_pem,
        1_700_000_000,
    )
    .unwrap();

    // Neither private_key_pem nor jwt -> fails closed.
    let mut neither = base_config(endpoint.clone(), String::new());
    neither.jwt = None;
    assert!(matches!(
        neither.validate(),
        Err(ConnectorError::Dispatch(_))
    ));

    // Both private_key_pem and jwt -> fails closed.
    let mut both = base_config(endpoint.clone(), priv_pem);
    both.jwt = Some(jwt.clone());
    assert!(matches!(both.validate(), Err(ConnectorError::Dispatch(_))));

    // Pre-minted jwt only -> succeeds and sends verbatim bearer.
    let mut jwt_only = base_config(endpoint, String::new());
    jwt_only.jwt = Some(jwt.clone());
    let transport = HttpSnowflakeTransport::new(&jwt_only, reqwest::Client::new()).unwrap();
    transport
        .insert_rows(
            "EVENTS_PIPE",
            vec![SnowflakeRowItem {
                fields: vec![("K".to_string(), serde_json::json!("ok"))],
            }],
            &jwt,
        )
        .await
        .expect("jwt-only succeeds");
    assert_eq!(state.posts.lock().unwrap()[0].auth, format!("Bearer {jwt}"));

    // 401 -> terminal Dispatch, 429 -> transient Connection.
    *state.force_post_status.lock().unwrap() = Some(401);
    let err_401 = transport
        .insert_rows(
            "EVENTS_PIPE",
            vec![SnowflakeRowItem {
                fields: vec![("K".to_string(), serde_json::json!("x"))],
            }],
            &jwt,
        )
        .await
        .expect_err("401 is terminal");
    assert!(matches!(err_401, ConnectorError::Dispatch(_)));

    *state.force_post_status.lock().unwrap() = Some(429);
    let err_429 = transport
        .insert_rows(
            "EVENTS_PIPE",
            vec![SnowflakeRowItem {
                fields: vec![("K".to_string(), serde_json::json!("x"))],
            }],
            &jwt,
        )
        .await
        .expect_err("429 is transient");
    assert!(matches!(err_429, ConnectorError::Connection(_)));

    server.abort();
}
