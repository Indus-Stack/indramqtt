//! Schema validation management for the v5 API.
//!
//! Provides schema validation configuration and metrics.
//! Validates MQTT publish payloads against schemas and SQL conditions.

use axum::{
    extract::Path,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use crate::errors::ApiError;

/// Maximum number of schema validations stored in memory.
/// Stated default bound from RULEBOOK §R-CLARIFY-1121.6.
pub const MAX_SCHEMA_VALIDATIONS: usize = 10_000;

static GLOBAL_VALIDATION_STORE: OnceLock<SchemaValidationStore> = OnceLock::new();

/// One validation check definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationCheck {
    /// Check type: sql, json, avro, protobuf, or external_http.
    #[serde(rename = "type")]
    pub check_type: String,
    /// SQL expression without a FROM clause for sql checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    /// Schema registry name for json, avro, protobuf, and external_http checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    /// Protobuf message definition name for protobuf checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_type: Option<String>,
}

/// One configured schema validation entry.
#[derive(Debug)]
pub struct ValidationRecord {
    pub name: String,
    pub topics: Vec<String>,
    pub checks: Vec<ValidationCheck>,
    pub strategy: String,
    pub failure_action: String,
    pub enable: bool,
    pub description: Option<String>,
    pub log_failure: Option<serde_json::Value>,
    pub tags: Vec<String>,
    pub matched: AtomicU64,
    pub succeeded: AtomicU64,
    pub failed: AtomicU64,
}

impl ValidationRecord {
    /// Converts the record to an API JSON value.
    pub fn to_json(&self) -> serde_json::Value {
        let mut map = serde_json::Map::new();
        map.insert(
            "name".to_string(),
            serde_json::Value::String(self.name.clone()),
        );
        map.insert(
            "topics".to_string(),
            serde_json::Value::Array(
                self.topics
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            ),
        );
        // INVARIANT: checks vector serializes to valid JSON array.
        let checks_val = serde_json::to_value(&self.checks).unwrap_or_default();
        map.insert("checks".to_string(), checks_val);
        map.insert(
            "strategy".to_string(),
            serde_json::Value::String(self.strategy.clone()),
        );
        map.insert(
            "failure_action".to_string(),
            serde_json::Value::String(self.failure_action.clone()),
        );
        map.insert("enable".to_string(), serde_json::Value::Bool(self.enable));
        if let Some(desc) = &self.description {
            map.insert(
                "description".to_string(),
                serde_json::Value::String(desc.clone()),
            );
        }
        if let Some(log_fail) = &self.log_failure {
            map.insert("log_failure".to_string(), log_fail.clone());
        }
        map.insert(
            "tags".to_string(),
            serde_json::Value::Array(
                self.tags
                    .iter()
                    .cloned()
                    .map(serde_json::Value::String)
                    .collect(),
            ),
        );
        serde_json::Value::Object(map)
    }

    /// Resets execution counters to zero.
    pub fn reset_counters(&self) {
        self.matched.store(0, Ordering::Relaxed);
        self.succeeded.store(0, Ordering::Relaxed);
        self.failed.store(0, Ordering::Relaxed);
    }
}

/// Request body for validation create and update.
#[derive(Debug, Clone, Deserialize)]
pub struct ValidationPayload {
    pub name: String,
    pub topics: Vec<String>,
    pub checks: Vec<ValidationCheck>,
    pub strategy: String,
    pub failure_action: String,
    #[serde(default = "default_enable")]
    pub enable: bool,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub log_failure: Option<serde_json::Value>,
    #[serde(default)]
    pub tags: Vec<String>,
}

fn default_enable() -> bool {
    true
}

/// Request body for reorder endpoint.
#[derive(Debug, Clone, Deserialize)]
pub struct ReorderPayload {
    pub order: Vec<String>,
}

/// Store for schema validations and rejection counts.
pub struct SchemaValidationStore {
    validations: RwLock<Vec<Arc<ValidationRecord>>>,
    rejections: AtomicU64,
    /// File in the data directory that holds the validations, so that
    /// drop and disconnect rules survive a restart (PR #124 review,
    /// finding 3). `None` keeps the store in memory only (tests).
    file: RwLock<Option<std::path::PathBuf>>,
    /// Serialize each API mutation with its disk snapshot.
    write_gate: Mutex<()>,
}

impl Default for SchemaValidationStore {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaValidationStore {
    /// Creates an empty validation store.
    pub fn new() -> Self {
        Self {
            validations: RwLock::new(Vec::new()),
            rejections: AtomicU64::new(0),
            file: RwLock::new(None),
            write_gate: Mutex::new(()),
        }
    }

    /// Load the validations from `path`, in their stored order, and save
    /// every later change there. A missing file means no validations. A
    /// file that cannot be read or holds an invalid entry is an error: the
    /// kernel then refuses to start, so a lost drop rule never fails open.
    pub fn attach_file(&self, path: std::path::PathBuf) -> Result<usize, String> {
        let items: Vec<ValidationPayload> = match crate::v5::state_file::read_json(&path)? {
            None => Vec::new(),
            Some(value) => serde_json::from_value(value)
                .map_err(|e| format!("cannot parse {}: {e}", path.display()))?,
        };
        self.clear();
        let count = items.len();
        for item in items {
            let name = item.name.clone();
            self.create(item)
                .map_err(|e| format!("{}: validation {name:?}: {e:?}", path.display()))?;
        }
        *self.file.write().unwrap_or_else(|p| p.into_inner()) = Some(path);
        Ok(count)
    }

    /// Save the validations to the attached file, in evaluation order.
    pub fn save(&self) -> Result<(), ApiError> {
        let path = self.file.read().unwrap_or_else(|p| p.into_inner()).clone();
        let Some(path) = path else {
            return Ok(());
        };
        let value = serde_json::Value::Array(self.list());
        crate::v5::state_file::write_json_atomic(&path, &value)
            .map_err(|e| ApiError::InternalError(format!("the change was not saved: {e}")))
    }

    /// Apply an API mutation and persist the resulting snapshot as one
    /// serialized operation. A later writer cannot save an older snapshot.
    pub fn mutate_and_save<T>(
        &self,
        change: impl FnOnce(&Self) -> Result<T, ApiError>,
    ) -> Result<T, ApiError> {
        let _gate = self.write_gate.lock().unwrap_or_else(|p| p.into_inner());
        let before = self
            .validations
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let result = change(self)?;
        if let Err(err) = self.save() {
            *self.validations.write().unwrap_or_else(|p| p.into_inner()) = before;
            return Err(err);
        }
        Ok(result)
    }

    /// Accesses the global singleton store.
    pub fn global() -> &'static Self {
        GLOBAL_VALIDATION_STORE.get_or_init(Self::new)
    }

    /// Returns whether any validation is configured.
    pub fn has_validations(&self) -> bool {
        let guard = match self.validations.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        !guard.is_empty()
    }

    /// Clears all validations and counters for testing.
    pub fn clear(&self) {
        let mut guard = match self.validations.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.clear();
        self.rejections.store(0, Ordering::Relaxed);
    }

    /// Returns rejection count when bound is reached.
    pub fn rejections(&self) -> u64 {
        self.rejections.load(Ordering::Relaxed)
    }

    /// Lists all validations in evaluation order.
    pub fn list(&self) -> Vec<serde_json::Value> {
        let guard = match self.validations.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.iter().map(|v| v.to_json()).collect()
    }

    /// Looks up a validation by name.
    pub fn get(&self, name: &str) -> Option<serde_json::Value> {
        let guard = match self.validations.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        guard.iter().find(|v| v.name == name).map(|v| v.to_json())
    }

    /// Appends a new validation at the end of the collection.
    pub fn create(&self, payload: ValidationPayload) -> Result<serde_json::Value, ApiError> {
        validate_payload_fields(&payload)?;
        let mut guard = match self.validations.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if guard.iter().any(|v| v.name == payload.name) {
            return Err(ApiError::AlreadyExists(format!(
                "validation named '{}' already exists",
                payload.name
            )));
        }
        if guard.len() >= MAX_SCHEMA_VALIDATIONS {
            self.rejections.fetch_add(1, Ordering::Relaxed);
            return Err(ApiError::AlreadyExists(
                "validation collection reached limit of 10000".to_string(),
            ));
        }
        let record = Arc::new(ValidationRecord {
            name: payload.name,
            topics: payload.topics,
            checks: payload.checks,
            strategy: payload.strategy,
            failure_action: payload.failure_action,
            enable: payload.enable,
            description: payload.description,
            log_failure: payload.log_failure,
            tags: payload.tags,
            matched: AtomicU64::new(0),
            succeeded: AtomicU64::new(0),
            failed: AtomicU64::new(0),
        });
        let json = record.to_json();
        guard.push(record);
        Ok(json)
    }

    /// Updates an existing validation and resets its counters.
    pub fn update(&self, payload: ValidationPayload) -> Result<serde_json::Value, ApiError> {
        validate_payload_fields(&payload)?;
        let mut guard = match self.validations.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let Some(pos) = guard.iter().position(|v| v.name == payload.name) else {
            return Err(ApiError::NotFound(format!(
                "validation '{}' not found",
                payload.name
            )));
        };
        let updated = Arc::new(ValidationRecord {
            name: payload.name,
            topics: payload.topics,
            checks: payload.checks,
            strategy: payload.strategy,
            failure_action: payload.failure_action,
            enable: payload.enable,
            description: payload.description,
            log_failure: payload.log_failure,
            tags: payload.tags,
            matched: AtomicU64::new(0),
            succeeded: AtomicU64::new(0),
            failed: AtomicU64::new(0),
        });
        let json = updated.to_json();
        guard[pos] = updated;
        Ok(json)
    }

    /// Removes a validation by name.
    pub fn delete(&self, name: &str) -> Result<(), ApiError> {
        let mut guard = match self.validations.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let initial_len = guard.len();
        guard.retain(|v| v.name != name);
        if guard.len() == initial_len {
            Err(ApiError::NotFound(format!("validation '{name}' not found")))
        } else {
            Ok(())
        }
    }

    /// Reorders validations according to the given name list.
    pub fn reorder(&self, order: &[String]) -> Result<(), ApiError> {
        let mut guard = match self.validations.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if order.len() != guard.len() {
            return Err(ApiError::BadRequest(
                "order length does not match validation count".to_string(),
            ));
        }
        let mut seen = HashSet::new();
        for name in order {
            if !seen.insert(name) {
                return Err(ApiError::BadRequest(format!(
                    "duplicate name '{name}' in order"
                )));
            }
            if !guard.iter().any(|v| &v.name == name) {
                return Err(ApiError::BadRequest(format!(
                    "unknown validation name '{name}' in order"
                )));
            }
        }
        let mut reordered = Vec::with_capacity(guard.len());
        for name in order {
            // INVARIANT: all names were checked to exist in guard.
            if let Some(pos) = guard.iter().position(|v| &v.name == name) {
                reordered.push(guard.remove(pos));
            }
        }
        *guard = reordered;
        Ok(())
    }

    /// Enables or disables a validation by name.
    pub fn set_enabled(&self, name: &str, enable: bool) -> Result<(), ApiError> {
        let mut guard = match self.validations.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let Some(pos) = guard.iter().position(|v| v.name == name) else {
            return Err(ApiError::NotFound(format!("validation '{name}' not found")));
        };
        let existing = &guard[pos];
        let updated = Arc::new(ValidationRecord {
            name: existing.name.clone(),
            topics: existing.topics.clone(),
            checks: existing.checks.clone(),
            strategy: existing.strategy.clone(),
            failure_action: existing.failure_action.clone(),
            enable,
            description: existing.description.clone(),
            log_failure: existing.log_failure.clone(),
            tags: existing.tags.clone(),
            matched: AtomicU64::new(existing.matched.load(Ordering::Relaxed)),
            succeeded: AtomicU64::new(existing.succeeded.load(Ordering::Relaxed)),
            failed: AtomicU64::new(existing.failed.load(Ordering::Relaxed)),
        });
        guard[pos] = updated;
        Ok(())
    }

    /// Returns metrics for a validation by name.
    pub fn metrics(&self, name: &str) -> Result<serde_json::Value, ApiError> {
        let guard = match self.validations.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let Some(existing) = guard.iter().find(|v| v.name == name) else {
            return Err(ApiError::NotFound(format!("validation '{name}' not found")));
        };
        Ok(serde_json::json!({
            "metrics": {
                "matched": existing.matched.load(Ordering::Relaxed),
                "succeeded": existing.succeeded.load(Ordering::Relaxed),
                "failed": existing.failed.load(Ordering::Relaxed),
            }
        }))
    }

    /// Resets metrics for a validation by name.
    pub fn reset_metrics(&self, name: &str) -> Result<(), ApiError> {
        let guard = match self.validations.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let Some(existing) = guard.iter().find(|v| v.name == name) else {
            return Err(ApiError::NotFound(format!("validation '{name}' not found")));
        };
        existing.reset_counters();
        Ok(())
    }

    /// Executes validation checks on matching topic and payload.
    /// Returns outcome, failure action, and matched validation name.
    pub async fn execute_validation(&self, topic: &str, payload: &[u8]) -> ExecutionOutcome {
        let topic_obj = match broker_protocol::Topic::new(topic.to_string()) {
            Ok(t) => t,
            Err(_) => return ExecutionOutcome::Passed,
        };

        let matching: Vec<Arc<ValidationRecord>> = {
            let guard = match self.validations.read() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            if guard.is_empty() {
                return ExecutionOutcome::Passed;
            }
            guard
                .iter()
                .filter(|v| {
                    v.enable
                        && v.topics.iter().any(|filter| {
                            broker_protocol::TopicFilter::new(filter.clone())
                                .map(|tf| tf.matches(&topic_obj))
                                .unwrap_or(false)
                        })
                })
                .cloned()
                .collect()
        };

        if matching.is_empty() {
            return ExecutionOutcome::Passed;
        }

        for validation in matching {
            validation.matched.fetch_add(1, Ordering::Relaxed);

            let check_passed = match validation.strategy.as_str() {
                "any_pass" => {
                    let mut any = false;
                    for check in &validation.checks {
                        if run_single_check(check, topic, payload).await {
                            any = true;
                            break;
                        }
                    }
                    any
                }
                _ => {
                    // Default strategy is all_pass.
                    let mut all = true;
                    for check in &validation.checks {
                        if !run_single_check(check, topic, payload).await {
                            all = false;
                            break;
                        }
                    }
                    all
                }
            };

            if check_passed {
                validation.succeeded.fetch_add(1, Ordering::Relaxed);
            } else {
                validation.failed.fetch_add(1, Ordering::Relaxed);
                return ExecutionOutcome::Failed {
                    validation_name: validation.name.clone(),
                    failure_action: validation.failure_action.clone(),
                    log_level: extract_log_level(&validation.log_failure),
                };
            }
        }

        ExecutionOutcome::Passed
    }
}

/// Execution outcome of schema validation checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionOutcome {
    Passed,
    Failed {
        validation_name: String,
        failure_action: String,
        log_level: String,
    },
}

fn extract_log_level(log_failure: &Option<serde_json::Value>) -> String {
    if let Some(val) = log_failure {
        if let Some(level) = val.get("level").and_then(|l| l.as_str()) {
            return level.to_lowercase();
        }
    }
    "warning".to_string()
}

fn validate_payload_fields(payload: &ValidationPayload) -> Result<(), ApiError> {
    if payload.name.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "validation name cannot be empty".to_string(),
        ));
    }
    if payload.topics.is_empty() {
        return Err(ApiError::BadRequest(
            "topics list cannot be empty".to_string(),
        ));
    }
    if payload.checks.is_empty() {
        return Err(ApiError::BadRequest(
            "checks list cannot be empty".to_string(),
        ));
    }
    if payload.strategy != "all_pass" && payload.strategy != "any_pass" {
        return Err(ApiError::BadRequest(
            "strategy must be 'all_pass' or 'any_pass'".to_string(),
        ));
    }
    if payload.failure_action != "drop"
        && payload.failure_action != "disconnect"
        && payload.failure_action != "ignore"
    {
        return Err(ApiError::BadRequest(
            "failure_action must be 'drop', 'disconnect', or 'ignore'".to_string(),
        ));
    }
    for check in &payload.checks {
        match check.check_type.as_str() {
            "sql" => {
                let Some(sql) = &check.sql else {
                    return Err(ApiError::BadRequest(
                        "sql check requires 'sql' field".to_string(),
                    ));
                };
                if sql.trim().is_empty() {
                    return Err(ApiError::BadRequest(
                        "sql field cannot be empty".to_string(),
                    ));
                }
            }
            "json" | "avro" | "external_http" => {
                let Some(schema) = &check.schema else {
                    return Err(ApiError::BadRequest(format!(
                        "{} check requires 'schema' field",
                        check.check_type
                    )));
                };
                if schema.trim().is_empty() {
                    return Err(ApiError::BadRequest(
                        "schema field cannot be empty".to_string(),
                    ));
                }
            }
            "protobuf" => {
                let Some(schema) = &check.schema else {
                    return Err(ApiError::BadRequest(
                        "protobuf check requires 'schema' field".to_string(),
                    ));
                };
                let Some(message_type) = &check.message_type else {
                    return Err(ApiError::BadRequest(
                        "protobuf check requires 'message_type' field".to_string(),
                    ));
                };
                if schema.trim().is_empty() || message_type.trim().is_empty() {
                    return Err(ApiError::BadRequest(
                        "schema and message_type cannot be empty".to_string(),
                    ));
                }
            }
            other => {
                return Err(ApiError::BadRequest(format!(
                    "unknown check type '{other}'"
                )));
            }
        }
    }
    Ok(())
}

async fn run_single_check(check: &ValidationCheck, topic: &str, payload: &[u8]) -> bool {
    match check.check_type.as_str() {
        "sql" => {
            let Some(sql) = &check.sql else { return false };
            let Ok(payload_json) = serde_json::from_slice::<serde_json::Value>(payload) else {
                return false;
            };
            let normalized_sql = normalize_sql_without_from(sql);
            match broker_rules::try_evaluate(Some(&normalized_sql), None, topic, &payload_json) {
                Ok((matched, _)) => matched,
                Err(_) => false,
            }
        }
        "json" => {
            let Some(schema_name) = &check.schema else {
                return false;
            };
            broker_rules::schema_serde::decode_schema(schema_name, payload, None).is_ok()
        }
        "avro" => {
            let Some(schema_name) = &check.schema else {
                return false;
            };
            broker_rules::schema_serde::decode_schema(schema_name, payload, None).is_ok()
        }
        "protobuf" => {
            let Some(schema_name) = &check.schema else {
                return false;
            };
            let Some(message_type) = &check.message_type else {
                return false;
            };
            broker_rules::schema_serde::decode_schema(schema_name, payload, Some(message_type))
                .is_ok()
        }
        "external_http" => {
            let Some(schema_name) = &check.schema else {
                return false;
            };
            let Some(stored) = broker_rules::schema_serde::get_schema(schema_name) else {
                return false;
            };
            run_external_http_check(&stored.schema, payload).await
        }
        _ => false,
    }
}

fn normalize_sql_without_from(sql: &str) -> String {
    let trimmed = sql.trim();
    let upper = trimmed.to_uppercase();
    if upper.contains(" FROM ") {
        return trimmed.to_string();
    }
    if upper.starts_with("SELECT ") {
        if let Some(pos) = upper.find(" WHERE ") {
            let select_part = &trimmed[..pos];
            let where_part = &trimmed[pos..];
            format!("{select_part} FROM \"#\"{where_part}")
        } else {
            format!("{trimmed} FROM \"#\"")
        }
    } else if upper.starts_with("WHERE ") {
        format!("SELECT * FROM \"#\" {trimmed}")
    } else {
        format!("SELECT * FROM \"#\" WHERE {trimmed}")
    }
}

async fn run_external_http_check(schema_params: &serde_json::Value, payload: &[u8]) -> bool {
    let Some(params) = schema_params.as_object() else {
        return false;
    };
    let Some(url) = params.get("url").and_then(|u| u.as_str()) else {
        return false;
    };
    let method = params
        .get("method")
        .and_then(|m| m.as_str())
        .unwrap_or("post")
        .to_lowercase();
    let timeout_ms = params
        .get("request_timeout")
        .and_then(|t| t.as_u64())
        .unwrap_or(5000);

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_millis(timeout_ms))
        .build()
    {
        Ok(c) => c,
        Err(_) => return false,
    };

    let mut req = if method == "get" {
        client.get(url)
    } else {
        client.post(url)
    };

    if let Some(headers_obj) = params.get("headers").and_then(|h| h.as_object()) {
        for (k, v) in headers_obj {
            if let Some(val_str) = v.as_str() {
                req = req.header(k.as_str(), val_str);
            }
        }
    }

    if method != "get" {
        req = req.body(payload.to_vec());
    }

    match req.send().await {
        Ok(resp) => resp.status().is_success(),
        Err(_) => false,
    }
}

// ---------------------------------------------------------------------------
// REST API Handlers
// ---------------------------------------------------------------------------

/// `GET /api/v5/schema_validations`
pub async fn list_schema_validations() -> Response {
    let list = SchemaValidationStore::global().list();
    (StatusCode::OK, Json(serde_json::Value::Array(list))).into_response()
}

/// `POST /api/v5/schema_validations`
pub async fn create_schema_validation(Json(payload): Json<ValidationPayload>) -> Response {
    let store = SchemaValidationStore::global();
    match store.mutate_and_save(|store| store.create(payload)) {
        Ok(created) => (StatusCode::CREATED, Json(created)).into_response(),
        Err(err) => err.into_response(),
    }
}

/// `PUT /api/v5/schema_validations`
pub async fn update_schema_validation(Json(payload): Json<ValidationPayload>) -> Response {
    let store = SchemaValidationStore::global();
    match store.mutate_and_save(|store| store.update(payload)) {
        Ok(updated) => (StatusCode::OK, Json(updated)).into_response(),
        Err(err) => err.into_response(),
    }
}

/// `POST /api/v5/schema_validations/reorder`
pub async fn reorder_schema_validations(Json(payload): Json<ReorderPayload>) -> Response {
    let store = SchemaValidationStore::global();
    match store.mutate_and_save(|store| store.reorder(&payload.order)) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => err.into_response(),
    }
}

/// `GET /api/v5/schema_validations/validation/{name}`
pub async fn get_schema_validation(Path(name): Path<String>) -> Response {
    match SchemaValidationStore::global().get(&name) {
        Some(val) => (StatusCode::OK, Json(serde_json::json!([val]))).into_response(),
        None => ApiError::NotFound(format!("schema validation '{name}' not found")).into_response(),
    }
}

/// `DELETE /api/v5/schema_validations/validation/{name}`
pub async fn delete_schema_validation(Path(name): Path<String>) -> Response {
    let store = SchemaValidationStore::global();
    match store.mutate_and_save(|store| store.delete(&name)) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => err.into_response(),
    }
}

/// `POST /api/v5/schema_validations/validation/{name}/enable/{enable}`
pub async fn set_schema_validation_enabled(
    Path((name, enable_str)): Path<(String, String)>,
) -> Response {
    let enable = match enable_str.to_lowercase().as_str() {
        "true" => true,
        "false" => false,
        _ => {
            return ApiError::BadRequest(format!(
                "invalid boolean text '{enable_str}', must be 'true' or 'false'"
            ))
            .into_response();
        }
    };
    let store = SchemaValidationStore::global();
    match store.mutate_and_save(|store| store.set_enabled(&name, enable)) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => err.into_response(),
    }
}

/// `GET /api/v5/schema_validations/validation/{name}/metrics`
pub async fn get_schema_validation_metrics(Path(name): Path<String>) -> Response {
    match SchemaValidationStore::global().metrics(&name) {
        Ok(metrics) => (StatusCode::OK, Json(metrics)).into_response(),
        Err(err) => err.into_response(),
    }
}

/// `POST /api/v5/schema_validations/validation/{name}/metrics/reset`
pub async fn reset_schema_validation_metrics(Path(name): Path<String>) -> Response {
    match SchemaValidationStore::global().reset_metrics(&name) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => err.into_response(),
    }
}
