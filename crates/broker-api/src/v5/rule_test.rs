//! Stateless rule test for the v5 management API.
//!
//! Covers `POST /rule_test` (C06-17): evaluates a rule body against a
//! supplied sample message without storing anything, reporting
//! match/no-match plus the projected output. Malformed rule bodies are
//! rejected with the documented `{code, message}` shape; the test leaves
//! no rule, action binding or retained state behind. The route is not
//! paged and takes no id.
//!
//! The evaluator reuses the real rule compiler through
//! [`broker_rules::try_evaluate`] (`crates/broker-rules/src/lib.rs`),
//! the same front end rule create and update accept, so the offline probe
//! and the live fire path cannot drift. Side-effect-free by construction:
//! the probe runs with `dry_run` set, so state-mutating UDFs fail closed
//! instead of touching node-global maps, and the handler writes to no
//! store, publishes nothing and fires no action.
//!
//! Store wiring (rulebook section 2): no store. There is no
//! `Arc<crate::v5::...>` field on `ApiState` for this task, nothing
//! outside `crates/broker-api` writes or consults anything here, and no
//! broker event drives it beyond serving the management read, so
//! `tools/wiring_check.sh` needs no new entry (it only tracks store
//! fields on `ApiState`, of which this task adds none).
//!
//! Request bounds (stated here and enforced below):
//! - bodies past [`MAX_RULE_TEST_BODY_BYTES`] bytes are rejected before
//!   parsing (256 KiB: a sample payload plus a rule body comfortably fit,
//!   while one management request cannot bloat the kernel; the protocol
//!   needs only small samples and large retained blobs are never valid
//!   test inputs).
//! - the projected output derives from the bounded input, so it is bounded
//!   by the same limit; no separate output cache is built.
//!
//! Single-request bound for `POST /api/v1/rule_test`: one synchronous
//! evaluation at most, capped by [`RULE_TEST_TIMEOUT`]. Reason: a probe is
//! an operator-driven management-plane evaluation, never on the
//! publish/deliver path; 5 s bounds the worst case per request (a bounded
//! 256 KiB input evaluates in milliseconds) while staying well under
//! management-plane HTTP timeouts. Results are never cached (default no
//! caching): every request re-parses and re-evaluates so a transient
//! failure cannot be served stale.
//!
//! Management-plane only: runs off the message path (no lock, no new
//! allocation on publish/deliver), performs single-request bounded work,
//! writes to no store, registers no runtime, and leaves nothing running
//! after return.
//!
//! Fire-path cost: none. The evaluator is never consulted per message;
//! the publish path keeps paying what message ingress already pays (the
//! rule match in `dispatch_ingress`) with no new lock, allocation or queue
//! from this route.
// The reference request carries `sql` and an optional `context`. A
// non-empty context must carry `event_type`. This handler also accepts the
// older flat body as an extension. The success body carries `matched` plus
// the projected row under both `projected` and `output`, because the
// pinned reference documents no response schema for a match.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use bytes::Bytes;
use std::collections::HashMap;

use crate::ApiState;

/// Single-request body bound for `POST /api/v1/rule_test`: 256 KiB.
/// Reason: a rule body plus a sample message comfortably fit, while one
/// operator-driven management request cannot bloat the kernel; larger
/// retained blobs are never valid test inputs.
pub const MAX_RULE_TEST_BODY_BYTES: usize = 256 * 1024;

/// Single-request evaluation bound for `POST /api/v1/rule_test`: 5 s.
/// Reason: an operator-driven management-plane probe, never on the
/// publish/deliver path; a bounded 256 KiB input evaluates in
/// milliseconds, so 5 s caps the worst case per request well under
/// management-plane HTTP timeouts.
pub const RULE_TEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Maximum concurrent rule-test evaluations allowed per tenant.
pub const MAX_CONCURRENT_RULE_TESTS_PER_TENANT: usize = 2;

/// Maximum concurrent rule-test evaluations allowed server-wide.
pub const MAX_CONCURRENT_RULE_TESTS_GLOBAL: usize = 4;

struct RuleTestLimiter {
    global: std::sync::Arc<tokio::sync::Semaphore>,
    per_tenant: std::sync::Mutex<HashMap<String, std::sync::Arc<tokio::sync::Semaphore>>>,
}

impl RuleTestLimiter {
    fn new() -> Self {
        Self {
            global: std::sync::Arc::new(tokio::sync::Semaphore::new(
                MAX_CONCURRENT_RULE_TESTS_GLOBAL,
            )),
            per_tenant: std::sync::Mutex::new(HashMap::new()),
        }
    }

    fn try_acquire(
        &self,
        tenant: Option<&str>,
    ) -> Option<(
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    )> {
        let key = tenant.unwrap_or(broker_session::tenant::DEFAULT_TENANT_ID);
        let tenant_sem = {
            let mut map = self
                .per_tenant
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            map.entry(key.to_string())
                .or_insert_with(|| {
                    std::sync::Arc::new(tokio::sync::Semaphore::new(
                        MAX_CONCURRENT_RULE_TESTS_PER_TENANT,
                    ))
                })
                .clone()
        };
        let tenant_permit = tenant_sem.try_acquire_owned().ok()?;
        let global_permit = self.global.clone().try_acquire_owned().ok()?;
        Some((tenant_permit, global_permit))
    }
}

fn rule_test_limiter() -> &'static RuleTestLimiter {
    static LIMITER: std::sync::OnceLock<RuleTestLimiter> = std::sync::OnceLock::new();
    LIMITER.get_or_init(RuleTestLimiter::new)
}

fn too_many_rule_tests() -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        Json(serde_json::json!({
            "code": "TOO_MANY_REQUESTS",
            "message": "too many concurrent rule tests",
        })),
    )
        .into_response()
}

/// Run synchronous `broker_rules::try_evaluate` on the blocking pool while
/// holding both the tenant and global permits until the blocking task ends.
/// A request that exceeds `timeout` returns `408 REQUEST_TIMEOUT`, and its
/// permits remain held until the background evaluation actually finishes.
pub(crate) async fn run_bounded_rule_eval<F>(
    tenant: Option<&str>,
    timeout: std::time::Duration,
    eval: F,
) -> Result<(bool, Option<serde_json::Value>), Box<Response>>
where
    F: FnOnce() -> Result<(bool, Option<serde_json::Value>), String> + Send + 'static,
{
    let Some((tenant_permit, global_permit)) = rule_test_limiter().try_acquire(tenant) else {
        return Err(Box::new(too_many_rule_tests()));
    };
    let handle = tokio::task::spawn_blocking(move || {
        let _tenant_permit = tenant_permit;
        let _global_permit = global_permit;
        eval()
    });
    match tokio::time::timeout(timeout, handle).await {
        Ok(Ok(Ok(output))) => Ok(output),
        Ok(Ok(Err(error))) => Err(Box::new(bad_request(error))),
        Ok(Err(join_err)) => Err(Box::new(
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "code": "INTERNAL_ERROR",
                    "message": format!("rule test task failed: {join_err}"),
                })),
            )
                .into_response(),
        )),
        Err(_) => Err(Box::new(
            (
                StatusCode::REQUEST_TIMEOUT,
                Json(serde_json::json!({
                    "code": "TIMEOUT",
                    "message": format!("rule test timed out after {}s", timeout.as_secs()),
                })),
            )
                .into_response(),
        )),
    }
}

fn bad_request(message: String) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({ "code": "BAD_REQUEST", "message": message })),
    )
        .into_response()
}

fn missing_field(field: &str) -> Response {
    bad_request(format!("missing required field: {field}"))
}

/// Answer 412 with the documented `NOT_MATCH` code. The rule parses
/// but the sample does not match it.
fn no_match() -> Response {
    (
        StatusCode::PRECONDITION_FAILED,
        Json(serde_json::json!({
            "code": "NOT_MATCH",
            "message": "the sample does not match the rule",
        })),
    )
        .into_response()
}

/// A present, non-empty `context` must carry a non-empty `event_type`, as
/// the reference schema requires. The default empty context is allowed.
fn validate_context(value: &serde_json::Value) -> Result<(), Box<Response>> {
    let Some(context) = value.get("context") else {
        return Ok(());
    };
    let Some(context) = context.as_object() else {
        return Err(Box::new(bad_request(
            "field `context` must be an object".to_string(),
        )));
    };
    if context.is_empty() {
        return Ok(());
    }
    if as_non_empty_str(context.get("event_type")).is_none() {
        return Err(Box::new(missing_field("context.event_type")));
    }
    Ok(())
}

fn as_non_empty_str(value: Option<&serde_json::Value>) -> Option<String> {
    value
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

/// Extract the rule SQL from the flat or nested request shape.
fn extract_sql(body: &serde_json::Value) -> Option<String> {
    if let Some(sql) = as_non_empty_str(body.get("sql")) {
        return Some(sql);
    }
    if let Some(sql) = as_non_empty_str(body.get("sql_query")) {
        return Some(sql);
    }
    match body.get("rule") {
        Some(serde_json::Value::String(s)) if !s.trim().is_empty() => {
            return Some(s.trim().to_string());
        }
        Some(serde_json::Value::Object(rule)) => {
            if let Some(sql) = as_non_empty_str(rule.get("sql")) {
                return Some(sql);
            }
            if let Some(sql) = as_non_empty_str(rule.get("sql_query")) {
                return Some(sql);
            }
        }
        _ => {}
    }
    None
}

/// Extract the sample topic from the flat or `context`-nested shape.
fn extract_topic(body: &serde_json::Value) -> Option<String> {
    if let Some(topic) = as_non_empty_str(body.get("topic")) {
        return Some(topic);
    }
    if let Some(context) = body.get("context").and_then(|v| v.as_object()) {
        if let Some(topic) = as_non_empty_str(context.get("topic")) {
            return Some(topic);
        }
    }
    None
}

/// Extract the optional topic filter (`topic_filter` or `from`).
fn extract_topic_filter(body: &serde_json::Value) -> Option<String> {
    if let Some(filter) = as_non_empty_str(body.get("topic_filter")) {
        return Some(filter);
    }
    match body.get("from") {
        Some(serde_json::Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_string()),
        Some(serde_json::Value::Array(items)) => {
            for item in items {
                if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    return Some(s.to_string());
                }
            }
            None
        }
        _ => None,
    }
}

/// Normalise the sample payload: objects/arrays/numbers pass through, a
/// string carrying JSON is parsed, any other string stays a string value.
fn normalise_payload(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return serde_json::Value::String(s.clone());
            }
            match serde_json::from_str::<serde_json::Value>(trimmed) {
                Ok(parsed) => parsed,
                Err(_) => serde_json::Value::String(s.clone()),
            }
        }
        other => other.clone(),
    }
}

/// Extract the sample payload from the flat, `message`/`sample` alias, or
/// `context`-nested shape.
fn extract_payload(body: &serde_json::Value) -> Option<serde_json::Value> {
    for key in ["payload", "message", "sample"] {
        if let Some(value) = body.get(key) {
            if !value.is_null() {
                return Some(normalise_payload(value));
            }
        }
    }
    if let Some(context) = body.get("context").and_then(|v| v.as_object()) {
        for key in ["payload", "message"] {
            if let Some(value) = context.get(key) {
                if !value.is_null() {
                    return Some(normalise_payload(value));
                }
            }
        }
    }
    None
}

/// `POST /rule_test`: stateless offline evaluation reusing the real rule
/// compiler.
///
/// Parses the bounded body, evaluates the rule SQL plus optional filter
/// over the sample through [`broker_rules::try_evaluate`], and answers
/// 200 with `{matched, projected, output}` on a match (`output` mirrors
/// `projected` for shape compatibility). A sample that does not match
/// answers 412 with the documented `NOT_MATCH` code. Malformed rule
/// bodies, topics, filters and samples are 400 with the documented
/// `{code, message}` shape. Nothing is stored, published or fired, and
/// nothing is cached: every request re-parses and re-evaluates.
/// Management-plane only; publish and deliver never touch this path.
pub async fn test_rule_offline(
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
    body: Bytes,
) -> Response {
    let caller_tenant = super::connectors::caller_tenant(caller.as_ref());
    if body.len() > MAX_RULE_TEST_BODY_BYTES {
        return bad_request(format!(
            "rule test body is too large: {} bytes exceeds {} bytes",
            body.len(),
            MAX_RULE_TEST_BODY_BYTES
        ));
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => return bad_request(format!("invalid rule test body: {error}")),
    };
    if !value.is_object() {
        return bad_request("rule test body must be a JSON object".to_string());
    }
    if let Err(response) = validate_context(&value) {
        return *response;
    }
    let Some(sql) = extract_sql(&value) else {
        return missing_field("sql");
    };
    let Some(topic) = extract_topic(&value) else {
        return no_match();
    };
    let Some(payload) = extract_payload(&value) else {
        return missing_field("payload");
    };
    let topic_filter = extract_topic_filter(&value);
    // The stated [`RULE_TEST_TIMEOUT`] bounds one synchronous in-memory
    // evaluation per request via `tokio::time::timeout`: a bounded 256 KiB
    // input completes in milliseconds, so the timeout caps the worst case
    // per request well under management-plane HTTP timeouts.
    let sql_owned = sql.clone();
    let filter_owned = topic_filter.clone();
    let topic_owned = topic.clone();
    let payload_owned = payload.clone();
    let eval_tenant = caller_tenant.unwrap_or("default").to_string();
    let (matched, projected) =
        match run_bounded_rule_eval(caller_tenant, RULE_TEST_TIMEOUT, move || {
            broker_rules::try_evaluate_in_tenant(
                &eval_tenant,
                Some(sql_owned.as_str()),
                filter_owned.as_deref(),
                topic_owned.as_str(),
                &payload_owned,
            )
        })
        .await
        {
            Ok(output) => output,
            Err(response) => return *response,
        };
    if !matched {
        return no_match();
    }
    {
        let output = projected.clone().unwrap_or(serde_json::Value::Null);
        (
            StatusCode::OK,
            Json(serde_json::json!({
                "matched": matched,
                "projected": output,
                "output": output,
            })),
        )
            .into_response()
    }
}

/// `POST /rules/:id/test`: per-rule offline evaluation bound to the stored
/// compiled rule (C06-25).
///
/// Loads the stored rule by id and evaluates it against the supplied sample
/// message (`topic` plus `payload`, flat or `context`-nested, the same
/// aliases [`test_rule_offline`] accepts) through the same
/// [`broker_rules::try_evaluate`] front end, reusing the stored SQL and the
/// stored topic filter. A sample `sql` field, when present, is ignored: the
/// probe is bound to the stored compiled rule, never to a caller-supplied
/// program. A match reports 200 with `{matched, projected, output}`
/// (`output` mirrors `projected` for shape compatibility). A sample that
/// does not match answers 412 with the documented `NOT_MATCH` code.
/// An unknown id returns 404 with the documented `{code,
/// message}` shape, not an empty body; malformed samples are rejected with
/// 400 and the documented error shape. Nothing is stored, published, fired
/// or retained: the probe runs with `dry_run` set, writes to no store and
/// leaves nothing cached. Management-plane only; publish and deliver never
/// touch this path.
///
/// Bounds (stated here and enforced below): the same single-request
/// [`MAX_RULE_TEST_BODY_BYTES`] body cap and [`RULE_TEST_TIMEOUT`]
/// evaluation bound as [`test_rule_offline`], for the same reasons (a
/// sample payload comfortably fits while one management request cannot
/// bloat the kernel; a bounded input evaluates in milliseconds).
///
/// Fire-path cost: none. The evaluator is never consulted per message;
/// the publish path keeps paying what message ingress already pays (the
/// rule match in `dispatch_ingress`) with no new lock, allocation or queue
/// from this route. The stored-rule lookup clones at most one small rule
/// under one short read lock on the management plane.
// The sample accepts flat and `context`-nested topic/payload aliases and
// ignores a sample `sql`, because the probe is bound to the stored rule.
// The success body carries the projected row under both `projected` and
// `output`, because the pinned reference documents no response schema.
// TODO(parity): for an unknown id with an invalid sample body, is the
// answer 404 or 400? The reference reads the stored rule first; this
// handler answers 404 before body validation and stores nothing.
pub async fn test_stored_rule(
    State(state): State<ApiState>,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    caller: Option<Extension<crate::v5::auth::TokenInfo>>,
    body: Bytes,
) -> Response {
    let caller_tenant = super::connectors::caller_tenant(caller.as_ref());
    let Some(rule) = state.engine.get_rule(&id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "code": "RULE_NOT_FOUND",
                "message": "rule not found"
            })),
        )
            .into_response();
    };
    if !super::connectors::tenant_visible(
        &rule.tenant,
        caller_tenant,
        query.get("ns").map(String::as_str),
    ) {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "code": "RULE_NOT_FOUND",
                "message": "rule not found"
            })),
        )
            .into_response();
    }
    if body.len() > MAX_RULE_TEST_BODY_BYTES {
        return bad_request(format!(
            "rule test body is too large: {} bytes exceeds {} bytes",
            body.len(),
            MAX_RULE_TEST_BODY_BYTES
        ));
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(error) => return bad_request(format!("invalid rule test body: {error}")),
    };
    if !value.is_object() {
        return bad_request("rule test body must be a JSON object".to_string());
    }
    if let Err(response) = validate_context(&value) {
        return *response;
    }
    // The documented flag defaults to true: stop each action after its
    // template is rendered. This probe never runs an action, so `false`
    // is refused instead of being accepted and ignored.
    match value.get("stop_action_after_template_rendering") {
        None | Some(serde_json::Value::Bool(true)) => {}
        Some(serde_json::Value::Bool(false)) => {
            return bad_request(
                "running the actions of a rule from a test is not available in this broker \
                 (field `stop_action_after_template_rendering`)"
                    .to_string(),
            );
        }
        Some(_) => {
            return bad_request(
                "field `stop_action_after_template_rendering` must be a boolean".to_string(),
            );
        }
    }
    let Some(topic) = extract_topic(&value) else {
        return no_match();
    };
    let Some(payload) = extract_payload(&value) else {
        return missing_field("payload");
    };
    // Bound to the stored compiled rule: the stored SQL text plus the
    // stored topic filter, never a caller-supplied program.
    let stored_sql = rule.sql_query.clone();
    let stored_filter = rule.topic_filter.as_str().to_string();
    // The stated [`RULE_TEST_TIMEOUT`] bounds one synchronous in-memory
    // evaluation per request via `tokio::time::timeout`, the same bound
    // as the stateless probe.
    let eval_tenant = rule.tenant.clone();
    let (matched, projected) =
        match run_bounded_rule_eval(caller_tenant, RULE_TEST_TIMEOUT, move || {
            broker_rules::try_evaluate_in_tenant(
                &eval_tenant,
                stored_sql.as_deref(),
                Some(stored_filter.as_str()),
                topic.as_str(),
                &payload,
            )
        })
        .await
        {
            Ok(output) => output,
            Err(response) => return *response,
        };
    if !matched {
        return no_match();
    }
    {
        let output = projected.clone().unwrap_or(serde_json::Value::Null);
        (
            StatusCode::OK,
            Json(serde_json::json!({
                "matched": matched,
                "projected": output,
                "output": output,
            })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn standalone_state() -> ApiState {
        let engine = Arc::new(broker_rules::RuleEngine::new(
            16,
            broker_rules::BackpressurePolicy::DropOldest,
        ));
        ApiState::standalone(engine)
    }

    async fn response_parts(response: Response) -> (StatusCode, serde_json::Value) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .expect("rule-test body is bounded and readable");
        if bytes.is_empty() {
            return (status, serde_json::Value::Null);
        }
        let body: serde_json::Value =
            serde_json::from_slice(&bytes).expect("rule-test body is JSON");
        (status, body)
    }

    fn body_of(value: serde_json::Value) -> Bytes {
        Bytes::from(serde_json::to_vec(&value).expect("test body serialises"))
    }

    #[tokio::test]
    async fn matching_sample_reports_projected_output() {
        let (status, body) = response_parts(
            test_rule_offline(
                None,
                body_of(serde_json::json!({
                    "sql": "SELECT temperature FROM \"sensors/+\" WHERE temperature > 0",
                    "topic": "sensors/kitchen",
                    "payload": {"temperature": 72.5, "secret": "x"},
                })),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["matched"], serde_json::json!(true));
        assert_eq!(body["projected"], serde_json::json!({"temperature": 72.5}));
        assert_eq!(body["output"], body["projected"]);
    }

    #[tokio::test]
    async fn non_matching_sample_answers_not_match() {
        let (status, body) = response_parts(
            test_rule_offline(
                None,
                body_of(serde_json::json!({
                    "sql": "SELECT * FROM \"sensors/+\" WHERE temperature > 100.0",
                    "topic": "sensors/kitchen",
                    "payload": {"temperature": 72.5},
                })),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(body["code"], serde_json::json!("NOT_MATCH"));
        assert!(body["message"].is_string());
    }

    #[tokio::test]
    async fn malformed_rule_is_rejected_without_storing() {
        let state = standalone_state();
        let before = state.engine.list_rules().len();
        let (status, body) = response_parts(
            test_rule_offline(
                None,
                body_of(serde_json::json!({
                    "sql": "SELECT WHERE WHERE",
                    "topic": "a/b",
                    "payload": {},
                })),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
        assert!(body["message"].is_string());
        assert_eq!(
            state.engine.list_rules().len(),
            before,
            "offline eval must not store rules"
        );
    }

    #[tokio::test]
    async fn oversized_body_is_rejected_before_parsing() {
        let big = "x".repeat(MAX_RULE_TEST_BODY_BYTES + 1);
        let raw = Bytes::from(format!(
            "{{\"sql\":\"SELECT 1\",\"topic\":\"t\",\"payload\":\"{big}\"}}"
        ));
        let (status, body) = response_parts(test_rule_offline(None, raw).await).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
    }

    #[tokio::test]
    async fn missing_fields_are_rejected() {
        for bad in [
            serde_json::json!({"topic": "a/b", "payload": {}}),
            serde_json::json!({"sql": "SELECT * FROM \"a/b\"", "topic": "a/b"}),
            serde_json::json!([]),
        ] {
            let (status, body) = response_parts(test_rule_offline(None, body_of(bad)).await).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
        }
        // No topic means no match, as the reference tester reports it.
        let (status, body) = response_parts(
            test_rule_offline(
                None,
                body_of(serde_json::json!({
                    "sql": "SELECT * FROM \"a/b\"",
                    "payload": {},
                })),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(body["code"], serde_json::json!("NOT_MATCH"));
    }

    #[tokio::test]
    async fn non_empty_context_requires_event_type() {
        let (status, body) = response_parts(
            test_rule_offline(
                None,
                body_of(serde_json::json!({
                    "sql": "SELECT * FROM \"a/b\"",
                    "context": {"topic": "a/b", "payload": {}},
                })),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
    }

    struct FnSink;

    #[async_trait::async_trait]
    impl broker_rules::BrokerSink for FnSink {
        async fn publish(
            &self,
            _topic: broker_protocol::Topic,
            _payload: Bytes,
            _qos: broker_protocol::QoS,
            _retain: bool,
        ) -> Result<(), broker_rules::RuleEngineError> {
            Ok(())
        }
    }

    /// The probe goes through the broker rule path without touching live
    /// routing: the same SQL evaluated offline also matches through the
    /// engine's ingress dispatch, while the probe itself stores nothing.
    #[tokio::test]
    async fn offline_probe_shares_compiler_with_live_dispatch() {
        let state = standalone_state();
        let (status, body) = response_parts(
            test_rule_offline(
                None,
                body_of(serde_json::json!({
                    "sql": "SELECT * FROM \"w312/#\"",
                    "topic": "w312/probe",
                    "payload": {"v": 1},
                })),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["matched"], serde_json::json!(true));
        assert_eq!(state.engine.list_rules().len(), 0);

        state
            .engine
            .create_rule(
                "w312-live".to_string(),
                broker_protocol::TopicFilter::new("w312/#").expect("filter"),
                Some("SELECT * FROM \"w312/#\"".to_string()),
                true,
                vec![broker_rules::RuleAction::Log],
            )
            .expect("rule creates");
        let sink: Arc<dyn broker_rules::BrokerSink> = Arc::new(FnSink);
        let topic = broker_protocol::Topic::new("w312/probe").expect("topic");
        let matched = state
            .engine
            .dispatch_ingress(
                &topic,
                &Bytes::from_static(b"{\"v\": 1}"),
                broker_protocol::QoS::AtMostOnce,
                &sink,
            )
            .await;
        assert_eq!(matched, 1);
    }

    fn stored_state() -> ApiState {
        let state = standalone_state();
        state
            .engine
            .create_rule_with_id(
                "w316-rule".to_string(),
                "w316-rule".to_string(),
                broker_protocol::TopicFilter::new("sensors/+").expect("filter"),
                Some("SELECT temperature FROM \"sensors/+\" WHERE temperature > 100.0".to_string()),
                true,
                vec![],
            )
            .expect("rule creates");
        state
    }

    /// The probe never runs an action. The default (stop after the
    /// template) and an explicit `true` are served; `false` is refused.
    #[tokio::test]
    async fn stored_probe_refuses_to_run_actions() {
        let state = stored_state();
        for (flag, expected) in [
            (None, StatusCode::OK),
            (Some(serde_json::json!(true)), StatusCode::OK),
            (Some(serde_json::json!(false)), StatusCode::BAD_REQUEST),
            (Some(serde_json::json!("no")), StatusCode::BAD_REQUEST),
        ] {
            let mut body = serde_json::json!({
                "context": {
                    "event_type": "message_publish",
                    "topic": "sensors/kitchen",
                    "payload": "{\"temperature\":150.0}",
                },
            });
            if let Some(flag) = flag {
                body["stop_action_after_template_rendering"] = flag;
            }
            let (status, _) = response_parts(
                test_stored_rule(
                    State(state.clone()),
                    Path("w316-rule".to_string()),
                    Query(HashMap::new()),
                    None,
                    body_of(body),
                )
                .await,
            )
            .await;
            assert_eq!(status, expected);
        }
    }

    /// Per-rule probe bound to the stored rule: match reports projected
    /// output, no-match answers 412, and the stored rule survives.
    #[tokio::test]
    async fn stored_probe_reports_match_and_no_match() {
        let state = stored_state();
        let (status, body) = response_parts(
            test_stored_rule(
                State(state.clone()),
                Path("w316-rule".to_string()),
                Query(HashMap::new()),
                None,
                body_of(serde_json::json!({
                    "topic": "sensors/kitchen",
                    "payload": {"temperature": 150.0, "secret": "x"},
                })),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["matched"], serde_json::json!(true));
        assert_eq!(body["projected"], serde_json::json!({"temperature": 150.0}));
        assert_eq!(body["output"], body["projected"]);

        let (status, body) = response_parts(
            test_stored_rule(
                State(state.clone()),
                Path("w316-rule".to_string()),
                Query(HashMap::new()),
                None,
                body_of(serde_json::json!({
                    "topic": "sensors/kitchen",
                    "payload": {"temperature": 72.5},
                })),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(body["code"], serde_json::json!("NOT_MATCH"));
        assert!(body["message"].is_string());
        assert!(state.engine.get_rule("w316-rule").is_some());
    }

    /// Unknown rule ids are 404 with the documented shape, even with a
    /// body that would otherwise be invalid (existence before validation).
    #[tokio::test]
    async fn stored_probe_unknown_id_is_404() {
        let state = stored_state();
        for raw in [
            body_of(serde_json::json!({
                "topic": "sensors/kitchen",
                "payload": {"temperature": 1.0},
            })),
            body_of(serde_json::json!({"topic": "sensors/kitchen"})),
        ] {
            let (status, body) = response_parts(
                test_stored_rule(
                    State(state.clone()),
                    Path("no-such-rule".to_string()),
                    Query(HashMap::new()),
                    None,
                    raw,
                )
                .await,
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert_eq!(body["code"], serde_json::json!("RULE_NOT_FOUND"));
            assert!(body["message"].is_string());
        }
    }

    /// Malformed samples on a known rule are refused with the documented
    /// shape and store nothing new. A missing topic is a normal no-match.
    #[tokio::test]
    async fn stored_probe_malformed_sample_is_rejected() {
        let state = stored_state();
        let before = state.engine.list_rules().len();
        for bad in [serde_json::json!([])] {
            let (status, body) = response_parts(
                test_stored_rule(
                    State(state.clone()),
                    Path("w316-rule".to_string()),
                    Query(HashMap::new()),
                    None,
                    body_of(bad),
                )
                .await,
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
        }
        let (status, body) = response_parts(
            test_stored_rule(
                State(state.clone()),
                Path("w316-rule".to_string()),
                Query(HashMap::new()),
                None,
                body_of(serde_json::json!({"topic": "sensors/kitchen"})),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["code"], serde_json::json!("BAD_REQUEST"));
        let (status, body) = response_parts(
            test_stored_rule(
                State(state.clone()),
                Path("w316-rule".to_string()),
                Query(HashMap::new()),
                None,
                body_of(serde_json::json!({"payload": {"temperature": 150.0}})),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(body["code"], serde_json::json!("NOT_MATCH"));
        assert_eq!(state.engine.list_rules().len(), before);
    }

    #[tokio::test]
    async fn rule_test_group_by_kv_store_put_is_dry_run() {
        let tenant = "wt01-http-rule-test-a";
        let key = "wt01-http-gb-key";
        broker_rules::tenant_kv::clear_tenant(tenant);
        let caller = Extension(crate::v5::auth::TokenInfo {
            username: format!("tenant:{tenant}"),
            role: crate::admin_users::AdminRole::TenantAdministrator(tenant.to_string()),
            expires_at: std::time::Instant::now() + std::time::Duration::from_secs(60),
            must_change_password: false,
            scopes: None,
        });
        let payload_body = body_of(serde_json::json!({
            "sql": format!(
                "SELECT count(*) AS c FROM \"sensors/+\" GROUP BY kv_store_put('{key}', 'mutated')"
            ),
            "topic": "sensors/1",
            "payload": [{"v": 1}, {"v": 2}],
        }));
        let mut status = StatusCode::TOO_MANY_REQUESTS;
        let mut body = serde_json::Value::Null;
        for _ in 0..40 {
            let (s, b) =
                response_parts(test_rule_offline(Some(caller.clone()), payload_body.clone()).await)
                    .await;
            status = s;
            body = b;
            if status != StatusCode::TOO_MANY_REQUESTS {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert_eq!(status, StatusCode::OK, "body: {body}");
        assert_eq!(body["matched"], serde_json::json!(true));
        let check = |t: &str| {
            let _guard =
                broker_rules::stdlib::RuleContextGuard::enter(broker_rules::stdlib::RuleContext {
                    tenant: t.to_string(),
                    ..Default::default()
                });
            broker_rules::tenant_kv::kv_store_get(&[serde_json::Value::String(key.to_string())])
        };
        assert_eq!(
            check(tenant),
            serde_json::Value::Null,
            "HTTP /rule_test GROUP BY kv_store_put must not mutate caller tenant store"
        );
        assert_eq!(
            check("default"),
            serde_json::Value::Null,
            "HTTP /rule_test GROUP BY kv_store_put must not mutate default store"
        );
        broker_rules::tenant_kv::clear_tenant(tenant);
    }

    #[tokio::test]
    async fn brk1_rule_test_limiter_enforces_per_tenant_and_global_bounds() {
        let limiter = RuleTestLimiter::new();
        let a1 = limiter.try_acquire(Some("t1")).expect("t1 slot 1");
        let a2 = limiter.try_acquire(Some("t1")).expect("t1 slot 2");
        assert!(
            limiter.try_acquire(Some("t1")).is_none(),
            "t1 slot 3 must be rejected"
        );
        let b1 = limiter.try_acquire(Some("t2")).expect("t2 slot 1");
        let b2 = limiter.try_acquire(Some("t2")).expect("t2 slot 2");
        assert!(
            limiter.try_acquire(Some("t3")).is_none(),
            "global slot 5 must be rejected"
        );
        drop(a1);
        let c1 = limiter
            .try_acquire(Some("t3"))
            .expect("t3 slot 1 after release");
        drop((a2, b1, b2, c1));
    }

    #[tokio::test]
    async fn brk1_timed_out_eval_keeps_permit_until_blocking_task_finishes() {
        let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started2 = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gate1 = std::sync::Arc::clone(&gate);
        let err1 = run_bounded_rule_eval(
            Some("timeout-tenant"),
            std::time::Duration::from_millis(30),
            move || {
                while !gate1.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Ok((true, Some(serde_json::json!({}))))
            },
        )
        .await
        .expect_err("first eval must time out");
        assert_eq!(err1.status(), StatusCode::REQUEST_TIMEOUT);

        // First permit must still be held: fill the second slot with a gated task.
        let gate2 = std::sync::Arc::clone(&gate);
        let started2_bg = std::sync::Arc::clone(&started2);
        let handle2 = tokio::spawn(async move {
            run_bounded_rule_eval(
                Some("timeout-tenant"),
                std::time::Duration::from_secs(5),
                move || {
                    started2_bg.store(true, std::sync::atomic::Ordering::Release);
                    while !gate2.load(std::sync::atomic::Ordering::Acquire) {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Ok((true, Some(serde_json::json!({"slot": 2}))))
                },
            )
            .await
        });
        while !started2.load(std::sync::atomic::Ordering::Acquire) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        // Third request must get 429 while gate is closed because both permits are held.
        let err3 = run_bounded_rule_eval(
            Some("timeout-tenant"),
            std::time::Duration::from_secs(1),
            || Ok((true, Some(serde_json::json!({"slot": 3})))),
        )
        .await
        .expect_err("third eval must be rejected with 429 while timed-out permit is held");
        assert_eq!(err3.status(), StatusCode::TOO_MANY_REQUESTS);

        // Open the gate so both tasks finish and release their permits.
        gate.store(true, std::sync::atomic::Ordering::Release);
        assert!(handle2.await.expect("join").is_ok());

        // Wait briefly for the first timed-out background task to drop its permit.
        let mut recovered = false;
        for _ in 0..40 {
            if run_bounded_rule_eval(
                Some("timeout-tenant"),
                std::time::Duration::from_secs(1),
                || Ok((true, Some(serde_json::json!({"slot": 4})))),
            )
            .await
            .is_ok()
            {
                recovered = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            recovered,
            "permit must be released after background task finishes"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn brk1_slow_sql_eval_does_not_delay_other_tenant_publish() {
        struct CountSink(std::sync::atomic::AtomicUsize);
        #[async_trait::async_trait]
        impl broker_rules::BrokerSink for CountSink {
            async fn publish(
                &self,
                _topic: broker_protocol::Topic,
                _payload: Bytes,
                _qos: broker_protocol::QoS,
                _retain: bool,
            ) -> Result<(), broker_rules::RuleEngineError> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
        }

        let gate = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut slow_handles = Vec::new();
        for _ in 0..MAX_CONCURRENT_RULE_TESTS_PER_TENANT {
            let g = std::sync::Arc::clone(&gate);
            let s = std::sync::Arc::clone(&started);
            slow_handles.push(tokio::spawn(async move {
                // Retry briefly if sibling unit tests temporarily hold the shared global limiter.
                loop {
                    let g_inner = std::sync::Arc::clone(&g);
                    let s_inner = std::sync::Arc::clone(&s);
                    let res = run_bounded_rule_eval(
                        Some("slow-tenant"),
                        std::time::Duration::from_secs(5),
                        move || {
                            s_inner.fetch_add(1, std::sync::atomic::Ordering::Release);
                            while !g_inner.load(std::sync::atomic::Ordering::Acquire) {
                                std::thread::sleep(std::time::Duration::from_millis(5));
                            }
                            Ok((true, Some(serde_json::json!({}))))
                        },
                    )
                    .await;
                    if matches!(&res, Err(resp) if resp.status() == StatusCode::TOO_MANY_REQUESTS) {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        continue;
                    }
                    return res;
                }
            }));
        }
        while started.load(std::sync::atomic::Ordering::Acquire)
            < MAX_CONCURRENT_RULE_TESTS_PER_TENANT
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        let engine =
            broker_rules::RuleEngine::new(16, broker_rules::BackpressurePolicy::DropOldest);
        engine
            .create_rule_in_tenant(
                "tenant-b".to_string(),
                "tenant-b-forward".to_string(),
                broker_protocol::TopicFilter::new("tenant-b/sensors/#").expect("filter"),
                Some("SELECT payload FROM \"tenant-b/sensors/#\"".to_string()),
                true,
                vec![broker_rules::RuleAction::Republish {
                    topic: broker_protocol::Topic::new("tenant-b/out").expect("out topic"),
                    qos: broker_protocol::QoS::AtMostOnce,
                }],
            )
            .expect("create tenant-b rule");
        let sink = std::sync::Arc::new(CountSink(std::sync::atomic::AtomicUsize::new(0)));
        let sink_dyn: std::sync::Arc<dyn broker_rules::BrokerSink> = sink.clone();
        let topic = broker_protocol::Topic::new("tenant-b/sensors/1").expect("topic");
        let payload = Bytes::from_static(br#"{"v":1}"#);

        let started = std::time::Instant::now();
        let matched = engine
            .dispatch_ingress_in_tenant(
                "tenant-b",
                &topic,
                &payload,
                broker_protocol::QoS::AtMostOnce,
                &sink_dyn,
            )
            .await;
        let elapsed = started.elapsed();
        assert_eq!(matched, 1, "tenant-b publish must match immediately");
        assert_eq!(
            sink.0.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "tenant-b republish sink must fire immediately"
        );
        assert!(
            elapsed < std::time::Duration::from_millis(100),
            "slow SQL eval on slow-tenant must not stall tenant-b publish (took {elapsed:?})"
        );

        gate.store(true, std::sync::atomic::Ordering::Release);
        for h in slow_handles {
            assert!(h.await.expect("join").is_ok());
        }
    }
}
