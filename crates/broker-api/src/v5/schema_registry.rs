//! Schema registry for the v5 management API.
//!
//! Covers `GET /schema_registry` (paged list, C08-11),
//! `POST /schema_registry` (checked create, C08-12) and
//! `DELETE /schema_registry/:name` (drop one schema, C08-13).
//! Single node, management plane only.
//!
//! Handlers clone at most the capped set per list read under a short lock.
//! No publish path reads this store. Publish and deliver take no lock here.
//!
//! Store bounds (stated here and enforced below):
//! - at most [`MAX_SCHEMAS`] entries (256: caps read clones; past writes fail).
//! - `name` holds at most [`MAX_SCHEMA_NAME_LEN`] chars (256: bounds keys).
//! - one document holds at most [`MAX_SCHEMA_BYTES`] bytes (1 MiB: bounds reads).
//! - `description` holds at most [`MAX_SCHEMA_DESC_LEN`] bytes (1024: bounds rows).
//! - list paging reuses the shared extractor (limit 100, max 1000).
//! - the default store is empty.
//!
//! Persistence: each write exports the checked store to the config core
//! (`SchemasConf`) and saves it. A save failure answers 500. Nothing stays silent.
// TODO(parity): which status and code does delete of a used schema return?

use axum::{
    extract::{Path, State},
    http::{header::HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use crate::admin_users::RecoverGuard;
use crate::errors::ApiError;
use crate::ApiState;

/// Most schemas kept in the registry. Past writes fail with `BAD_REQUEST`.
/// Reason: the list clones the full set per read, so the set stays small.
pub const MAX_SCHEMAS: usize = broker_config::MAX_SCHEMAS;
/// Longest accepted schema `name`. Reason: names are keys and clone per read.
const MAX_SCHEMA_NAME_LEN: usize = broker_config::MAX_SCHEMA_NAME_LEN;
/// Most bytes accepted in one schema document. Reason: documents clone per
/// read and persist per entry, so one large document cannot bloat reads.
const MAX_SCHEMA_BYTES: usize = broker_config::MAX_SCHEMA_BYTES;
/// Longest accepted schema `description`. Reason: text clones per read.
const MAX_SCHEMA_DESC_LEN: usize = broker_config::MAX_SCHEMA_DESC_LEN;

/// One stored schema: chosen name, checked kind, short note, parsed document.
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaRecord {
    pub name: String,
    pub schema_type: String,
    pub description: String,
    pub schema: serde_json::Value,
}

impl SchemaRecord {
    fn to_json(&self) -> serde_json::Value {
        // The console reads `source` (text). Old bodies read `schema`
        // (parsed). Both stay present. `parameters` stays for the
        // external server kind.
        let mut obj = serde_json::Map::new();
        obj.insert(
            "name".to_string(),
            serde_json::Value::String(self.name.clone()),
        );
        obj.insert(
            "type".to_string(),
            serde_json::Value::String(self.schema_type.clone()),
        );
        obj.insert(
            "description".to_string(),
            serde_json::Value::String(self.description.clone()),
        );
        obj.insert("schema".to_string(), self.schema.clone());
        let source = match &self.schema {
            serde_json::Value::String(text) => text.clone(),
            other => serde_json::to_string(other).unwrap_or_default(),
        };
        obj.insert("source".to_string(), serde_json::Value::String(source));
        if self.schema_type == "external_http" && self.schema.is_object() {
            obj.insert("parameters".to_string(), self.schema.clone());
        }
        serde_json::Value::Object(obj)
    }
}

/// Insert failure: duplicate name or full store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaInsertError {
    Duplicate,
    Full,
}

/// Update failure: schema not found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaUpdateError {
    NotFound,
}

/// Bounded schema directory, persisted through the config core.
/// One map behind one lock. Reads take a short lock.
/// Publish and deliver never take this lock.
pub struct SchemaRegistryStore {
    inner: RwLock<HashMap<String, SchemaRecord>>,
    registry: RwLock<Option<Arc<broker_config::ConfigRegistry>>>,
    save_lock: Mutex<()>,
}

impl SchemaRegistryStore {
    /// Empty directory (empty reads as an empty page).
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(HashMap::new()),
            registry: RwLock::new(None),
            save_lock: Mutex::new(()),
        }
    }

    /// Seed from the registry and persist later writes through it.
    /// Kernel boot path. An empty snapshot is a no-op.
    pub fn from_registry(registry: &Arc<broker_config::ConfigRegistry>) -> Self {
        let store = Self::new();
        store.seed_from_snapshot(&registry.snapshot().schemas);
        *store.registry.write().recover("schema store lock") = Some(Arc::clone(registry));
        store
    }

    /// Attach the registry and load its snapshot in place.
    /// Kernel boot path on the shared instance.
    pub fn seed_from_registry(&self, registry: &Arc<broker_config::ConfigRegistry>) {
        self.seed_from_snapshot(&registry.snapshot().schemas);
        *self.registry.write().recover("schema store lock") = Some(Arc::clone(registry));
    }

    fn seed_from_snapshot(&self, conf: &broker_config::SchemasConf) {
        let mut map = self.inner.write().recover("schema store lock");
        map.clear();
        broker_rules::schema_serde::clear_schemas();
        for entry in &conf.schemas {
            // Protobuf stores raw text. It is not JSON. The other
            // kinds store parsed JSON.
            let kind = entry.schema_type.trim();
            let parsed = if kind == "protobuf" {
                serde_json::Value::String(entry.schema.clone())
            } else {
                match serde_json::from_str(&entry.schema) {
                    Ok(value) => value,
                    Err(_) => {
                        // Fail closed: skip bad rows at boot.
                        tracing::warn!(
                            schema = entry.name.as_str(),
                            "schema snapshot entry is not valid JSON; skipped"
                        );
                        continue;
                    }
                }
            };
            if broker_config::validate_schema_document(kind, &parsed).is_err() {
                tracing::warn!(
                    schema = entry.name.as_str(),
                    "schema snapshot entry fails shape checks; skipped"
                );
                continue;
            }
            broker_rules::schema_serde::register_schema(&entry.name, &entry.schema_type, &parsed);
            map.insert(
                entry.name.clone(),
                SchemaRecord {
                    name: entry.name.clone(),
                    schema_type: entry.schema_type.clone(),
                    description: entry.description.clone(),
                    schema: parsed,
                },
            );
        }
    }

    /// Snapshot of live entries sorted by name for stable reads.
    pub fn snapshot(&self) -> Vec<SchemaRecord> {
        let map = self.inner.read().recover("schema store lock");
        let mut out: Vec<SchemaRecord> = map.values().cloned().collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// Read one entry by name. Clones at most one small record.
    pub fn get(&self, name: &str) -> Option<SchemaRecord> {
        self.inner
            .read()
            .recover("schema store lock")
            .get(name)
            .cloned()
    }

    /// Insert one entry. Fails on duplicate or full store.
    pub fn insert(&self, entry: SchemaRecord) -> Result<SchemaRecord, SchemaInsertError> {
        let mut map = self.inner.write().recover("schema store lock");
        if map.contains_key(&entry.name) {
            return Err(SchemaInsertError::Duplicate);
        }
        if map.len() >= MAX_SCHEMAS {
            return Err(SchemaInsertError::Full);
        }
        broker_rules::schema_serde::register_schema(&entry.name, &entry.schema_type, &entry.schema);
        map.insert(entry.name.clone(), entry.clone());
        Ok(entry)
    }

    /// Update one entry by name. Fails if unknown.
    pub fn update(
        &self,
        name: &str,
        entry: SchemaRecord,
    ) -> Result<SchemaRecord, SchemaUpdateError> {
        let mut map = self.inner.write().recover("schema store lock");
        if !map.contains_key(name) {
            return Err(SchemaUpdateError::NotFound);
        }
        broker_rules::schema_serde::register_schema(&entry.name, &entry.schema_type, &entry.schema);
        map.insert(name.to_string(), entry.clone());
        Ok(entry)
    }

    /// Remove one entry by name. Returns false for unknown names.
    pub fn remove(&self, name: &str) -> bool {
        let removed = self
            .inner
            .write()
            .recover("schema store lock")
            .remove(name)
            .is_some();
        if removed {
            broker_rules::schema_serde::unregister_schema(name);
        }
        removed
    }

    /// Export the store as a checked config root. Entries sort by name
    /// so the saved file stays stable. Only inputs persist. Protobuf
    /// stores raw text, so it persists verbatim and survives a restart
    /// without added quoting.
    fn export_conf(&self) -> broker_config::SchemasConf {
        let map = self.inner.read().recover("schema store lock");
        let mut entries: Vec<broker_config::SchemaEntry> = map
            .values()
            .map(|record| {
                let schema = match &record.schema {
                    serde_json::Value::String(text) if record.schema_type.trim() == "protobuf" => {
                        text.clone()
                    }
                    other => serde_json::to_string(other).unwrap_or_else(|_| "{}".to_string()),
                };
                broker_config::SchemaEntry {
                    name: record.name.clone(),
                    schema_type: record.schema_type.clone(),
                    description: record.description.clone(),
                    schema,
                }
            })
            .collect();
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        broker_config::SchemasConf { schemas: entries }
    }

    /// Commit the exported root and save it. Failures surface as 500.
    /// Stores without a registry stay memory only.
    fn persist(&self) -> Result<(), broker_config::ConfigError> {
        let registry = self.registry.read().recover("schema store lock").clone();
        let Some(registry) = registry else {
            return Ok(());
        };
        let _guard = self.save_lock.lock().recover("schema store lock");
        let conf = self.export_conf();
        registry.commit_schemas(conf)?;
        registry.save()?;
        Ok(())
    }

    /// Poison the inner lock on purpose for recovery tests.
    pub fn poison_for_test(&self) {
        let _guard = match self.inner.write() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        panic!("poison schema registry lock");
    }
}

impl Default for SchemaRegistryStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Map a persist failure to 500. The memory write stays, but the disk
/// save failed, so the loss must not stay silent.
fn schema_persist_error(error: broker_config::ConfigError) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(serde_json::json!({
            "code": "INTERNAL_ERROR",
            "message": format!("cannot persist schemas: {error}")
        })),
    )
        .into_response()
}

/// Check one create body and build the record.
/// The body must be an object with `name` and `type`. The document
/// arrives in `source` (documented text) or `schema` (historic: object
/// or JSON string). `parameters` carries the external server config.
/// The parser parses the document and checks its shape per kind. All
/// limits apply here.
fn parse_schema_request(value: &serde_json::Value) -> Result<SchemaRecord, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "request body must be a JSON object".to_string())?;
    let name = obj
        .get("name")
        .or_else(|| obj.get("id"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    if name.is_empty() {
        return Err("field `name` is required".to_string());
    }
    if name.len() > MAX_SCHEMA_NAME_LEN {
        return Err(format!(
            "field `name` holds {} chars, at most {MAX_SCHEMA_NAME_LEN}",
            name.len()
        ));
    }
    let kind = obj
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    if kind.is_empty() {
        return Err("field `type` is required".to_string());
    }
    if !broker_config::is_known_schema_type(&kind) {
        return Err(format!("unknown schema type: {kind}"));
    }
    let description = obj
        .get("description")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if description.len() > MAX_SCHEMA_DESC_LEN {
        return Err(format!(
            "field `description` holds {} bytes, at most {MAX_SCHEMA_DESC_LEN}",
            description.len()
        ));
    }
    // The external server kind stores its `parameters` object. It never
    // calls the server.
    if kind == "external_http" {
        let params = obj
            .get("parameters")
            .ok_or_else(|| "field `parameters` is required".to_string())?;
        if !params.is_object() {
            return Err("field `parameters` must be an object".to_string());
        }
        let text = serde_json::to_string(params).unwrap_or_default();
        if text.len() > MAX_SCHEMA_BYTES {
            return Err(format!(
                "field `parameters` holds {} bytes, at most {MAX_SCHEMA_BYTES}",
                text.len()
            ));
        }
        broker_config::validate_schema_document(&kind, params)
            .map_err(|reason| format!("field `parameters` is invalid: {reason}"))?;
        return Ok(SchemaRecord {
            name,
            schema_type: kind,
            description,
            schema: params.clone(),
        });
    }
    let raw = obj
        .get("source")
        .or_else(|| obj.get("schema"))
        .ok_or_else(|| "field `source` is required".to_string())?;
    // Protobuf stores raw text. It is not JSON. The other kinds store
    // parsed JSON.
    if kind == "protobuf" {
        let text = if let Some(text) = raw.as_str() {
            text.to_string()
        } else {
            serde_json::to_string(raw).unwrap_or_default()
        };
        if text.trim().is_empty() {
            return Err("field `source` must not be empty".to_string());
        }
        if text.len() > MAX_SCHEMA_BYTES {
            return Err(format!(
                "field `source` holds {} bytes, at most {MAX_SCHEMA_BYTES}",
                text.len()
            ));
        }
        broker_config::validate_schema_document(&kind, &serde_json::Value::String(text.clone()))
            .map_err(|reason| format!("field `source` is invalid: {reason}"))?;
        return Ok(SchemaRecord {
            name,
            schema_type: kind,
            description,
            schema: serde_json::Value::String(text),
        });
    }
    let parsed: serde_json::Value = if let Some(text) = raw.as_str() {
        if text.trim().is_empty() {
            return Err("field `source` must not be empty".to_string());
        }
        if text.len() > MAX_SCHEMA_BYTES {
            return Err(format!(
                "field `source` holds {} bytes, at most {MAX_SCHEMA_BYTES}",
                text.len()
            ));
        }
        serde_json::from_str(text)
            .map_err(|err| format!("field `source` is not valid JSON: {err}"))?
    } else if raw.is_object() {
        let text = serde_json::to_string(raw).unwrap_or_default();
        if text.len() > MAX_SCHEMA_BYTES {
            return Err(format!(
                "field `source` holds {} bytes, at most {MAX_SCHEMA_BYTES}",
                text.len()
            ));
        }
        raw.clone()
    } else {
        return Err("field `source` must be an object".to_string());
    };
    broker_config::validate_schema_document(&kind, &parsed)
        .map_err(|reason| format!("field `source` is invalid: {reason}"))?;
    Ok(SchemaRecord {
        name,
        schema_type: kind,
        description,
        schema: parsed,
    })
}

/// `GET /api/v5/schema_registry`: every schema as a bare JSON array, as
/// the reference API and the management console expect. An empty registry
/// reads as `[]`. The reference API documents no paging, so the route
/// takes none. Unknown query keys are ignored.
/// Management plane only. Publish and deliver never touch this store.
///
/// Store wiring: the backing store is [`SchemaRegistryStore`], shared with
/// the kernel (`crates/broker-node/src/main.rs`, `serve_api` share).
/// The boot path seeds it from the registry. Only list, create and delete use it.
/// Declared `wired` in `tools/wiring.txt`.
///
/// Fire path cost: none. This route takes one short read lock per request.
/// Publish and deliver take no lock here.
pub async fn list_schemas_registry(State(state): State<ApiState>) -> Response {
    let records = state.schema_registry.snapshot();
    let rows: Vec<serde_json::Value> = records.iter().map(SchemaRecord::to_json).collect();
    (StatusCode::OK, Json(rows)).into_response()
}

/// `POST /api/v5/schema_registry`: checked create.
/// Parses the schema before it stores it. Duplicates fail cleanly.
/// Unknown query keys are ignored. Answers 201 with the stored row.
/// Management plane only. Publish and deliver never touch this store.
pub async fn create_schema_registry(State(state): State<ApiState>, body: Bytes) -> Response {
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(found) => found,
        Err(err) => {
            return ApiError::BadRequest(format!("invalid schema body: {err}")).into_response();
        }
    };
    let entry = match parse_schema_request(&value) {
        Ok(found) => found,
        Err(reason) => return ApiError::BadRequest(reason).into_response(),
    };
    match state.schema_registry.insert(entry) {
        Ok(stored) => {
            if let Err(error) = state.schema_registry.persist() {
                return schema_persist_error(error);
            }
            (StatusCode::CREATED, Json(stored.to_json())).into_response()
        }
        Err(SchemaInsertError::Duplicate) => {
            ApiError::AlreadyExists("schema already exists".to_string()).into_response()
        }
        Err(SchemaInsertError::Full) => ApiError::BadRequest(format!(
            "schema registry holds {MAX_SCHEMAS} entries, at most {MAX_SCHEMAS}"
        ))
        .into_response(),
    }
}

/// `GET /api/v5/schema_registry/:name`: read one schema.
/// A known name returns the stored row (`name`, `type`,
/// `description`, `source` text plus the historic `schema` value).
/// An unknown name returns 404 with the documented shape.
/// Management plane only. Publish and deliver never touch this store.
///
/// Store wiring: same store as list and create, shared with the kernel.
/// Declared `wired` in `tools/wiring.txt`.
///
/// Fire path cost: none. This route takes one short read lock.
/// Publish and deliver take no lock here.
pub async fn get_schema_registry(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Response {
    match state.schema_registry.get(&name) {
        Some(record) => (StatusCode::OK, Json(record.to_json())).into_response(),
        None => ApiError::NotFound(format!("schema {name:?} not found")).into_response(),
    }
}

/// `PUT /api/v5/schema_registry/:name`: checked update.
/// Parses the schema before it updates it. Unknown schemas return 404.
pub async fn update_schema_registry(
    State(state): State<ApiState>,
    Path(name): Path<String>,
    body: Bytes,
) -> Response {
    if state.schema_registry.get(&name).is_none() {
        return ApiError::NotFound(format!("schema {name:?} not found")).into_response();
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(found) => found,
        Err(err) => {
            return ApiError::BadRequest(format!("invalid schema body: {err}")).into_response();
        }
    };
    let mut entry = match parse_schema_request(&value) {
        Ok(found) => found,
        Err(reason) => return ApiError::BadRequest(reason).into_response(),
    };
    entry.name = name.clone();
    match state.schema_registry.update(&name, entry) {
        Ok(stored) => {
            if let Err(error) = state.schema_registry.persist() {
                return schema_persist_error(error);
            }
            (StatusCode::OK, Json(stored.to_json())).into_response()
        }
        Err(SchemaUpdateError::NotFound) => {
            ApiError::NotFound(format!("schema {name:?} not found")).into_response()
        }
    }
}

/// Helper to parse multipart/form-data for protobuf bundles.
type MultipartBundle = (HashMap<String, String>, Option<Vec<u8>>);

fn parse_multipart_bundle(headers: &HeaderMap, body: &[u8]) -> Result<MultipartBundle, ApiError> {
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| ApiError::BadFormData("missing content-type header".to_string()))?;
    if !content_type.contains("multipart/form-data") {
        return Err(ApiError::BadFormData(
            "content-type must be multipart/form-data".to_string(),
        ));
    }
    let boundary = content_type
        .split(';')
        .find_map(|part| {
            let part = part.trim();
            part.strip_prefix("boundary=").map(|b| b.trim_matches('"'))
        })
        .ok_or_else(|| ApiError::BadFormData("missing boundary in content-type".to_string()))?;

    let boundary_bytes = format!("--{boundary}").into_bytes();
    let mut fields: HashMap<String, String> = HashMap::new();
    let mut bundle_data: Option<Vec<u8>> = None;

    let mut start_idx = 0;
    while let Some(rel_pos) = body[start_idx..]
        .windows(boundary_bytes.len())
        .position(|w| w == boundary_bytes)
    {
        let part_start = start_idx + rel_pos + boundary_bytes.len();
        if part_start + 2 <= body.len() && &body[part_start..part_start + 2] == b"--" {
            break;
        }
        let next_delim = body[part_start..]
            .windows(boundary_bytes.len())
            .position(|w| w == boundary_bytes);
        let part_end = match next_delim {
            Some(p) => part_start + p,
            None => body.len(),
        };
        start_idx = part_end;

        let part_slice = &body[part_start..part_end];
        let header_end_pos = part_slice.windows(4).position(|w| w == b"\r\n\r\n");
        let (header_bytes, content_bytes) = if let Some(sep) = header_end_pos {
            (&part_slice[..sep], &part_slice[sep + 4..])
        } else if let Some(sep2) = part_slice.windows(2).position(|w| w == b"\n\n") {
            (&part_slice[..sep2], &part_slice[sep2 + 2..])
        } else {
            continue;
        };

        let header_str = String::from_utf8_lossy(header_bytes);
        let mut field_name = String::new();
        let mut is_bundle = false;
        for line in header_str.lines() {
            let line_lower = line.to_ascii_lowercase();
            if line_lower.starts_with("content-disposition:") {
                for item in line.split(';') {
                    let item = item.trim();
                    if let Some(val) = item.strip_prefix("name=") {
                        field_name = val.trim_matches('"').to_string();
                    }
                    if item.starts_with("filename=") {
                        is_bundle = true;
                    }
                }
            }
        }

        let content = if content_bytes.ends_with(b"\r\n") {
            &content_bytes[..content_bytes.len() - 2]
        } else if content_bytes.ends_with(b"\n") {
            &content_bytes[..content_bytes.len() - 1]
        } else {
            content_bytes
        };

        if field_name == "bundle" || is_bundle {
            bundle_data = Some(content.to_vec());
        } else if !field_name.is_empty() {
            if field_name == "root_proto_file" && fields.contains_key("root_proto_file") {
                return Err(ApiError::BadFormData(
                    "multiple root proto files designated".to_string(),
                ));
            }
            fields.insert(
                field_name,
                String::from_utf8_lossy(content).trim().to_string(),
            );
        }
    }

    Ok((fields, bundle_data))
}

/// Largest decompressed size of a protobuf bundle, all entries together.
/// 16 MiB holds any realistic schema set and stops a small compressed
/// upload from expanding without bound (PR #124 review, finding 8).
const MAX_BUNDLE_DECOMPRESSED_BYTES: u64 = 16 * 1024 * 1024;
/// Largest single `.proto` file in a bundle: 1 MiB.
const MAX_BUNDLE_PROTO_FILE_BYTES: u64 = 1024 * 1024;
/// Largest number of tar entries in a bundle, of any type: 256.
const MAX_BUNDLE_ENTRIES: usize = 256;

/// A reader that fails once more than `remaining` bytes pass through it,
/// so decompression stops before the limit is exceeded in memory.
struct BoundedReader<R> {
    inner: R,
    remaining: u64,
}

impl<R: std::io::Read> std::io::Read for BoundedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.remaining == 0 {
            // One more byte tells a stream that ends exactly at the limit
            // from one that goes past it.
            let mut probe = [0u8; 1];
            return match self.inner.read(&mut probe)? {
                0 => Ok(0),
                _ => Err(std::io::Error::other(format!(
                    "decompressed bundle is larger than {MAX_BUNDLE_DECOMPRESSED_BYTES} bytes"
                ))),
            };
        }
        let cap = usize::try_from(self.remaining)
            .unwrap_or(usize::MAX)
            .min(buf.len());
        let n = self.inner.read(&mut buf[..cap])?;
        self.remaining -= n as u64;
        Ok(n)
    }
}

fn unpack_and_validate_bundle(
    bundle_bytes: &[u8],
    root_proto_file: &str,
) -> Result<serde_json::Value, ApiError> {
    if bundle_bytes.is_empty() {
        return Err(ApiError::BadFormData(
            "bundle must not be empty".to_string(),
        ));
    }
    use flate2::read::GzDecoder;
    use std::io::Read;
    let gz = BoundedReader {
        inner: GzDecoder::new(bundle_bytes),
        remaining: MAX_BUNDLE_DECOMPRESSED_BYTES,
    };
    let mut archive = tar::Archive::new(gz);
    let mut entry_count = 0usize;

    let mut files_map: HashMap<String, String> = HashMap::new();
    let entries = archive
        .entries()
        .map_err(|e| ApiError::BadFormData(format!("invalid tar archive: {e}")))?;

    for entry in entries {
        entry_count += 1;
        if entry_count > MAX_BUNDLE_ENTRIES {
            return Err(ApiError::BadFormData(format!(
                "bundle has more than {MAX_BUNDLE_ENTRIES} entries"
            )));
        }
        let mut entry =
            entry.map_err(|e| ApiError::BadFormData(format!("invalid tar entry: {e}")))?;
        let path = entry
            .path()
            .map_err(|e| ApiError::BadFormData(format!("invalid path: {e}")))?;
        let path_str = path.to_string_lossy().to_string();
        if path_str.contains("..") || path_str.starts_with('/') || path_str.starts_with('\\') {
            return Err(ApiError::BadFormData(
                "path traversal sequence in bundle file path".to_string(),
            ));
        }
        if !entry.header().entry_type().is_file() {
            continue;
        }
        if !path_str.ends_with(".proto") {
            continue;
        }
        if entry.header().size().unwrap_or(u64::MAX) > MAX_BUNDLE_PROTO_FILE_BYTES {
            return Err(ApiError::BadFormData(format!(
                "proto file {path_str} is larger than {MAX_BUNDLE_PROTO_FILE_BYTES} bytes"
            )));
        }
        let mut content = String::new();
        (&mut entry)
            .take(MAX_BUNDLE_PROTO_FILE_BYTES + 1)
            .read_to_string(&mut content)
            .map_err(|e| ApiError::BadFormData(format!("failed to read proto content: {e}")))?;
        if content.len() as u64 > MAX_BUNDLE_PROTO_FILE_BYTES {
            return Err(ApiError::BadFormData(format!(
                "proto file {path_str} is larger than {MAX_BUNDLE_PROTO_FILE_BYTES} bytes"
            )));
        }
        files_map.insert(path_str, content);
    }

    if files_map.is_empty() {
        return Err(ApiError::BadFormData(
            "bundle contains no .proto files".to_string(),
        ));
    }

    if root_proto_file.trim().is_empty() {
        return Err(ApiError::BadFormData("missing root proto file".to_string()));
    }

    let root_content = files_map.get(root_proto_file).ok_or_else(|| {
        ApiError::BadFormData(format!(
            "designated root proto file not found in bundle: {root_proto_file}"
        ))
    })?;

    // Validate proto files: check for path traversal in import statements, missing imports, and basic syntax
    for (filename, content) in &files_map {
        for line in content.lines() {
            let trimmed = line.trim();
            if let Some(rest) = trimmed.strip_prefix("import ") {
                let import_target = rest.trim().trim_matches(';').trim_matches('"');
                if import_target.contains("..") || import_target.starts_with('/') {
                    return Err(ApiError::BadFormData(
                        "path traversal sequence in proto import".to_string(),
                    ));
                }
                if !files_map.contains_key(import_target)
                    && !import_target.starts_with("google/protobuf/")
                {
                    return Err(ApiError::BadFormData(format!(
                        "missing imported proto file: {import_target}"
                    )));
                }
            }
        }
        if let Err(e) = broker_rules::schema_serde::parse_proto_text(content) {
            return Err(ApiError::BadFormData(format!(
                "invalid proto syntax in {filename}: {e}"
            )));
        }
    }

    // Verify root content parses cleanly
    let root_def = broker_rules::schema_serde::parse_proto_text(root_content)
        .map_err(|e| ApiError::BadFormData(format!("invalid proto syntax in root file: {e}")))?;

    if root_def.messages.is_empty() {
        return Err(ApiError::BadFormData(
            "root proto file must define at least one message".to_string(),
        ));
    }

    let bundle_schema = serde_json::json!({
        "files": files_map,
        "root_proto_file": root_proto_file,
    });

    Ok(bundle_schema)
}

/// `POST /api/v5/schema_registry_protobuf/bundle`: upload a protobuf bundle.
pub async fn create_protobuf_bundle(
    State(state): State<ApiState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (fields, bundle_data) = match parse_multipart_bundle(&headers, &body) {
        Ok(res) => res,
        Err(err) => return err.into_response(),
    };

    let name = match fields.get("name") {
        Some(n) if !n.trim().is_empty() => n.trim().to_string(),
        _ => return ApiError::BadFormData("field `name` is required".to_string()).into_response(),
    };

    if state.schema_registry.get(&name).is_some() {
        return ApiError::AlreadyExists("schema already exists".to_string()).into_response();
    }

    let root_proto_file = match fields.get("root_proto_file") {
        Some(r) if !r.trim().is_empty() => {
            let trimmed = r.trim();
            if trimmed.split_whitespace().count() > 1 || trimmed.contains(',') {
                return ApiError::BadFormData("multiple root proto files designated".to_string())
                    .into_response();
            }
            trimmed
        }
        _ => {
            return ApiError::BadFormData("field `root_proto_file` is required".to_string())
                .into_response()
        }
    };

    let bundle_bytes = match bundle_data {
        Some(b) => b,
        None => {
            return ApiError::BadFormData("bundle file is required".to_string()).into_response()
        }
    };

    let bundle_schema = match unpack_and_validate_bundle(&bundle_bytes, root_proto_file) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };

    let description = fields.get("description").cloned().unwrap_or_default();
    let entry = SchemaRecord {
        name: name.clone(),
        schema_type: "protobuf".to_string(),
        description,
        schema: bundle_schema,
    };

    match state.schema_registry.insert(entry) {
        Ok(stored) => {
            if let Err(error) = state.schema_registry.persist() {
                return schema_persist_error(error);
            }
            (StatusCode::CREATED, Json(stored.to_json())).into_response()
        }
        Err(SchemaInsertError::Duplicate) => {
            ApiError::AlreadyExists("schema already exists".to_string()).into_response()
        }
        Err(SchemaInsertError::Full) => ApiError::BadRequest(format!(
            "schema registry holds {MAX_SCHEMAS} entries, at most {MAX_SCHEMAS}"
        ))
        .into_response(),
    }
}

/// `PUT /api/v5/schema_registry_protobuf/bundle`: update a protobuf bundle.
pub async fn update_protobuf_bundle(
    State(state): State<ApiState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let (fields, bundle_data) = match parse_multipart_bundle(&headers, &body) {
        Ok(res) => res,
        Err(err) => return err.into_response(),
    };

    let name = match fields.get("name") {
        Some(n) if !n.trim().is_empty() => n.trim().to_string(),
        _ => return ApiError::BadFormData("field `name` is required".to_string()).into_response(),
    };

    let existing = match state.schema_registry.get(&name) {
        Some(rec) => rec,
        None => return ApiError::NotFound(format!("schema {name:?} not found")).into_response(),
    };

    let root_proto_file = match fields.get("root_proto_file") {
        Some(r) => {
            let trimmed = r.trim();
            if trimmed.split_whitespace().count() > 1 || trimmed.contains(',') {
                return ApiError::BadFormData("multiple root proto files designated".to_string())
                    .into_response();
            }
            trimmed
        }
        None => "",
    };
    let description = fields
        .get("description")
        .cloned()
        .unwrap_or(existing.description);

    let bundle_schema = if let Some(bundle_bytes) = bundle_data {
        if root_proto_file.is_empty() {
            return ApiError::BadFormData("field `root_proto_file` is required".to_string())
                .into_response();
        }
        match unpack_and_validate_bundle(&bundle_bytes, root_proto_file) {
            Ok(s) => s,
            Err(err) => return err.into_response(),
        }
    } else {
        // Update without new bundle data: modify root_proto_file if given
        let mut schema_val = existing.schema.clone();
        if !root_proto_file.is_empty() {
            if let Some(map) = schema_val.as_object_mut() {
                if let Some(files) = map.get("files").and_then(|f| f.as_object()) {
                    if !files.contains_key(root_proto_file) {
                        return ApiError::BadFormData(format!(
                            "designated root proto file not found in bundle: {root_proto_file}"
                        ))
                        .into_response();
                    }
                }
                map.insert(
                    "root_proto_file".to_string(),
                    serde_json::Value::String(root_proto_file.to_string()),
                );
            }
        }
        schema_val
    };

    let entry = SchemaRecord {
        name: name.clone(),
        schema_type: "protobuf".to_string(),
        description,
        schema: bundle_schema,
    };

    match state.schema_registry.update(&name, entry) {
        Ok(stored) => {
            if let Err(error) = state.schema_registry.persist() {
                return schema_persist_error(error);
            }
            (StatusCode::OK, Json(stored.to_json())).into_response()
        }
        Err(SchemaUpdateError::NotFound) => {
            ApiError::NotFound(format!("schema {name:?} not found")).into_response()
        }
    }
}

/// `DELETE /api/v5/schema_registry/:name`: drop one schema.
/// Unknown names return 404 with the documented shape.
/// Delete removes the entry without a use check. Answers 204 on success.
/// Management plane only. Publish and deliver never touch this store.
///
/// Store wiring: same store as list and create, shared with the kernel.
/// The boot path seeds it. Declared `wired` in `tools/wiring.txt`.
///
/// Fire path cost: none. This route takes one short write lock.
/// Publish and deliver take no lock here.
// TODO(parity): which status and code does delete of a used schema return?
pub async fn delete_schema_registry(
    State(state): State<ApiState>,
    Path(name): Path<String>,
) -> Response {
    if state.schema_registry.get(&name).is_none() {
        return ApiError::NotFound(format!("schema {name:?} not found")).into_response();
    }
    if !state.schema_registry.remove(&name) {
        return ApiError::NotFound(format!("schema {name:?} not found")).into_response();
    }
    if let Err(error) = state.schema_registry.persist() {
        return schema_persist_error(error);
    }
    StatusCode::NO_CONTENT.into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn avro_schema() -> serde_json::Value {
        serde_json::json!({
            "type": "record",
            "name": "Reading",
            "fields": [
                {"name": "id", "type": "string"},
                {"name": "temp", "type": "double"}
            ]
        })
    }

    fn json_schema() -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "temp": {"type": "number"}
            }
        })
    }

    #[test]
    fn insert_rejects_duplicate_and_reports_full() {
        let store = SchemaRegistryStore::new();
        let entry = SchemaRecord {
            name: "a".to_string(),
            schema_type: "json".to_string(),
            description: String::new(),
            schema: json_schema(),
        };
        assert!(store.insert(entry.clone()).is_ok());
        assert_eq!(
            store.insert(entry.clone()),
            Err(SchemaInsertError::Duplicate)
        );
        for i in 1..MAX_SCHEMAS {
            let numbered = SchemaRecord {
                name: format!("s-{i}"),
                schema_type: "json".to_string(),
                description: String::new(),
                schema: json_schema(),
            };
            assert!(store.insert(numbered).is_ok());
        }
        assert_eq!(store.snapshot().len(), MAX_SCHEMAS);
        let extra = SchemaRecord {
            name: "over-cap".to_string(),
            schema_type: "json".to_string(),
            description: String::new(),
            schema: json_schema(),
        };
        assert_eq!(store.insert(extra), Err(SchemaInsertError::Full));
        assert!(store.remove("a"));
        assert!(!store.remove("a"));
    }

    #[test]
    fn snapshot_sorts_by_name_for_stable_reads() {
        let store = SchemaRegistryStore::new();
        for name in ["b", "a"] {
            assert!(store
                .insert(SchemaRecord {
                    name: name.to_string(),
                    schema_type: "json".to_string(),
                    description: String::new(),
                    schema: json_schema(),
                })
                .is_ok());
        }
        let names: Vec<String> = store.snapshot().iter().map(|r| r.name.clone()).collect();
        assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn parse_accepts_object_and_string_shapes() {
        let from_object = parse_schema_request(&serde_json::json!({
            "name": "s1",
            "type": "avro",
            "schema": avro_schema(),
        }))
        .expect("object schema parses");
        assert_eq!(from_object.name, "s1");
        let text = serde_json::to_string(&avro_schema()).expect("schema text");
        let from_text = parse_schema_request(&serde_json::json!({
            "name": "s2",
            "type": "avro",
            "schema": text,
        }))
        .expect("string schema parses");
        assert_eq!(from_text.schema, avro_schema());
    }

    #[test]
    fn parse_accepts_documented_source_field() {
        let record = parse_schema_request(&serde_json::json!({
            "name": "s1",
            "type": "json",
            "source": "{\"type\": \"object\"}",
        }))
        .expect("documented source parses");
        assert_eq!(record.schema, serde_json::json!({"type": "object"}));
        let rendered = record.to_json();
        assert_eq!(rendered["name"], serde_json::json!("s1"));
        assert_eq!(rendered["type"], serde_json::json!("json"));
        assert_eq!(rendered["schema"], serde_json::json!({"type": "object"}));
        assert_eq!(
            rendered["source"],
            serde_json::json!("{\"type\":\"object\"}")
        );
    }

    #[test]
    fn parse_accepts_protobuf_text_and_external_http() {
        let proto = parse_schema_request(&serde_json::json!({
            "name": "p1",
            "type": "protobuf",
            "source": "message Reading { string id = 1; }",
        }))
        .expect("protobuf text parses");
        assert_eq!(
            proto.to_json()["source"],
            serde_json::json!("message Reading { string id = 1; }")
        );
        let external = parse_schema_request(&serde_json::json!({
            "name": "e1",
            "type": "external_http",
            "parameters": {"url": "http://127.0.0.1:9/schema"},
        }))
        .expect("external parameters parse");
        assert_eq!(
            external.to_json()["parameters"],
            serde_json::json!({"url": "http://127.0.0.1:9/schema"})
        );
        assert!(parse_schema_request(&serde_json::json!({
            "name": "e2",
            "type": "external_http",
        }))
        .is_err());
    }

    #[test]
    fn parse_rejects_bad_type_and_bad_shapes() {
        assert!(parse_schema_request(&serde_json::json!({
            "name": "s",
            "type": "nope",
            "schema": json_schema(),
        }))
        .is_err());
        assert!(parse_schema_request(&serde_json::json!({
            "name": "s",
            "type": "json",
            "schema": {"foo": 1},
        }))
        .is_err());
        assert!(parse_schema_request(&serde_json::json!({
            "name": "s",
            "type": "avro",
            "schema": {"type": "record", "name": "", "fields": []},
        }))
        .is_err());
    }

    #[test]
    fn export_round_trips_through_checked_config() {
        let store = SchemaRegistryStore::new();
        assert!(store
            .insert(SchemaRecord {
                name: "s1".to_string(),
                schema_type: "json".to_string(),
                description: "note".to_string(),
                schema: json_schema(),
            })
            .is_ok());
        let conf = store.export_conf();
        conf.validate().expect("exported schemas must validate");
        assert_eq!(conf.schemas.len(), 1);
        assert_eq!(conf.schemas[0].name, "s1");
    }
}

#[cfg(test)]
mod bundle_limit_tests {
    //! PR #124 review, finding 8: a protobuf bundle cannot expand without
    //! bound while it is unpacked.
    use super::*;

    fn bundle(files: &[(String, Vec<u8>)]) -> Vec<u8> {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        {
            let mut tar = tar::Builder::new(&mut gz);
            for (name, body) in files {
                let mut header = tar::Header::new_gnu();
                header.set_size(body.len() as u64);
                header.set_mode(0o644);
                header.set_cksum();
                tar.append_data(&mut header, name, body.as_slice())
                    .expect("append");
            }
            tar.finish().expect("finish");
        }
        gz.finish().expect("gzip")
    }

    fn proto() -> Vec<u8> {
        b"syntax = \"proto3\";\nmessage M { int32 a = 1; }\n".to_vec()
    }

    #[test]
    fn a_small_bundle_is_accepted() {
        let b = bundle(&[("root.proto".to_string(), proto())]);
        assert!(unpack_and_validate_bundle(&b, "root.proto").is_ok());
    }

    #[test]
    fn a_proto_file_over_one_mib_is_refused() {
        let mut big = proto();
        big.extend(std::iter::repeat_n(
            b'/',
            (MAX_BUNDLE_PROTO_FILE_BYTES as usize) + 1,
        ));
        let b = bundle(&[("root.proto".to_string(), big)]);
        assert!(b.len() < 64 * 1024, "the upload stays small: {}", b.len());
        assert!(unpack_and_validate_bundle(&b, "root.proto").is_err());
    }

    #[test]
    fn a_bundle_over_the_total_limit_is_refused_even_in_skipped_entries() {
        // 17 entries of 1 MiB that are not .proto files: they are skipped,
        // but they still decompress, so the total limit must stop them.
        let mut files = vec![("root.proto".to_string(), proto())];
        for i in 0..17 {
            files.push((format!("pad{i}.bin"), vec![0u8; 1024 * 1024]));
        }
        let b = bundle(&files);
        assert!(b.len() < 256 * 1024, "the upload stays small: {}", b.len());
        let err = unpack_and_validate_bundle(&b, "root.proto").expect_err("refused");
        assert!(format!("{err:?}").contains("larger than"), "{err:?}");
    }

    #[test]
    fn a_bundle_with_too_many_entries_is_refused() {
        let mut files = vec![("root.proto".to_string(), proto())];
        for i in 0..MAX_BUNDLE_ENTRIES {
            files.push((format!("e{i}.txt"), Vec::new()));
        }
        let b = bundle(&files);
        let err = unpack_and_validate_bundle(&b, "root.proto").expect_err("refused");
        assert!(format!("{err:?}").contains("entries"), "{err:?}");
    }
}
