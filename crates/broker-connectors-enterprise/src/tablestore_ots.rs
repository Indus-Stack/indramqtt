//! Alibaba Cloud Tablestore (OTS) canonical signing, PlainBuffer binary
//! encoder, and Protobuf wire codec for API version `2015-12-31`.
//!
//! Supports timeseries (`POST /PutTimeseriesData`) and wide-column
//! (`POST /BatchWriteRow`) requests with `application/x-protobuf` bodies.

use std::{collections::BTreeMap, time::Duration};

use base64::Engine;
pub use broker_connectors::rfc3339_millis as format_ots_date;
use broker_connectors::{hmac_sha1, now_millis, ConnectorError, Result};
use md5::Digest;
use prost::Message;
use serde_json::Value;

use crate::tablestore::{OtsRow, OtsValue, TablestoreSinkConfig};

/// OTS API version, request paths, and Protobuf content type.
pub const OTS_API_VERSION: &str = "2015-12-31";
pub const PUT_TIMESERIES_DATA_PATH: &str = "/PutTimeseriesData";
pub const BATCH_WRITE_ROW_PATH: &str = "/BatchWriteRow";
pub const OTS_PROTOBUF_CONTENT_TYPE: &str = "application/x-protobuf";

/// PlainBuffer format tags and CRC-8 polynomial (`0x07`).
pub const PLAIN_BUFFER_HEADER: u32 = 0x75;
pub const TAG_ROW_PK: u8 = 0x01;
pub const TAG_ROW_DATA: u8 = 0x02;
pub const TAG_CELL: u8 = 0x03;
pub const TAG_CELL_NAME: u8 = 0x04;
pub const TAG_CELL_VALUE: u8 = 0x05;
pub const TAG_CELL_TYPE: u8 = 0x06;
pub const TAG_CELL_TIMESTAMP: u8 = 0x07;
pub const TAG_ROW_CHECKSUM: u8 = 0x09;
pub const TAG_CELL_CHECKSUM: u8 = 0x0A;
pub const CRC8_POLY: u8 = 0x07;

const VT_INTEGER: u8 = 0x00;
const VT_DOUBLE: u8 = 0x01;
const VT_BOOLEAN: u8 = 0x02;
const VT_STRING: u8 = 0x03;
const VT_BLOB: u8 = 0x07;
const OP_PUT: i32 = 1;
const ROW_EXISTENCE_IGNORE: i32 = 0;
const ROWS_SERIALIZE_PROTO_BUFFER: i32 = 2;

/// Compute CRC-8 (`0x07` polynomial) over `data` from initial value `0`.
pub fn crc8(data: &[u8]) -> u8 {
    crc8_update(0, data)
}

/// Update a running CRC-8 (`0x07` polynomial) over `data`.
pub fn crc8_update(mut crc: u8, data: &[u8]) -> u8 {
    for &byte in data {
        crc ^= byte;
        for _ in 0..8 {
            crc = if (crc & 0x80) != 0 {
                (crc << 1) ^ CRC8_POLY
            } else {
                crc << 1
            };
        }
    }
    crc
}

/// Compute `Base64(MD5(body))` for `x-ots-contentmd5`.
pub fn content_md5_b64(body: &[u8]) -> String {
    let mut digest = md5::Md5::new();
    digest.update(body);
    base64::engine::general_purpose::STANDARD.encode(digest.finalize())
}

// `format_ots_date` is re-exported above from `broker_connectors::rfc3339_millis`.

/// Signed `x-ots-*` headers for one OTS HTTP POST request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtsSignedHeaders {
    pub sts_token: Option<String>,
    pub signature: String,
}

/// Build `"{uri}\nPOST\n\n{sorted_x_ots_headers_excluding_signature}\n"`.
pub fn canonical_string_to_sign(uri: &str, headers: &[(&str, &str)]) -> String {
    let mut items: Vec<(String, &str)> = headers
        .iter()
        .filter_map(|(k, v)| {
            let lower = k.to_ascii_lowercase();
            (lower.starts_with("x-ots-") && lower != "x-ots-signature").then(|| (lower, v.trim()))
        })
        .collect();
    items.sort_by(|a, b| a.0.cmp(&b.0));
    let lines: Vec<String> = items.into_iter().map(|(k, v)| format!("{k}:{v}")).collect();
    format!("{uri}\nPOST\n\n{}\n", lines.join("\n"))
}

/// Sign an OTS POST request using HMAC-SHA1 over the canonical string.
pub fn sign_ots_request(
    uri: &str,
    access_key_id: &str,
    access_key_secret: &str,
    instance_name: &str,
    date: &str,
    content_md5: &str,
    sts_token: Option<&str>,
) -> OtsSignedHeaders {
    let mut pairs = vec![
        ("x-ots-apiversion", OTS_API_VERSION),
        ("x-ots-accesskeyid", access_key_id),
        ("x-ots-instancename", instance_name),
        ("x-ots-date", date),
        ("x-ots-contentmd5", content_md5),
    ];
    let clean_sts = sts_token.map(str::trim).filter(|t| !t.is_empty());
    if let Some(token) = clean_sts {
        pairs.push(("x-ots-ststoken", token));
    }
    let canonical = canonical_string_to_sign(uri, &pairs);
    let mac = hmac_sha1(access_key_secret.as_bytes(), canonical.as_bytes());
    OtsSignedHeaders {
        sts_token: clean_sts.map(str::to_string),
        signature: base64::engine::general_purpose::STANDARD.encode(mac),
    }
}

/// Typed PlainBuffer cell value.
#[derive(Debug, Clone, PartialEq)]
pub enum PlainCellValue {
    Integer(i64),
    Double(f64),
    Boolean(bool),
    String(String),
    Binary(Vec<u8>),
}

/// Map JSON to a PlainBuffer cell value (objects/arrays as UTF-8 strings; null omitted).
pub fn json_to_plain_cell(value: &Value) -> Option<PlainCellValue> {
    match value {
        Value::Null => None,
        Value::Bool(b) => Some(PlainCellValue::Boolean(*b)),
        Value::Number(n) => n
            .as_i64()
            .map(PlainCellValue::Integer)
            .or_else(|| n.as_f64().map(PlainCellValue::Double)),
        Value::String(s) => Some(PlainCellValue::String(s.clone())),
        Value::Array(_) | Value::Object(_) => Some(PlainCellValue::String(value.to_string())),
    }
}

fn encode_plain_cell(
    buf: &mut Vec<u8>,
    name: &str,
    value: &PlainCellValue,
    ts_ms: Option<i64>,
) -> u8 {
    buf.extend_from_slice(&[TAG_CELL, TAG_CELL_NAME]);
    buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
    buf.extend_from_slice(name.as_bytes());
    let mut cell_crc = crc8(name.as_bytes());
    buf.push(TAG_CELL_VALUE);
    let flen: u32 = match value {
        PlainCellValue::Integer(_) | PlainCellValue::Double(_) => 9,
        PlainCellValue::Boolean(_) => 2,
        PlainCellValue::String(s) => 5 + s.len() as u32,
        PlainCellValue::Binary(b) => 5 + b.len() as u32,
    };
    buf.extend_from_slice(&flen.to_le_bytes());
    let val_start = buf.len();
    match value {
        PlainCellValue::Integer(i) => {
            buf.push(VT_INTEGER);
            buf.extend_from_slice(&i.to_le_bytes());
        }
        PlainCellValue::Double(f) => {
            buf.push(VT_DOUBLE);
            buf.extend_from_slice(&f.to_le_bytes());
        }
        PlainCellValue::Boolean(b) => {
            buf.push(VT_BOOLEAN);
            buf.push(u8::from(*b));
        }
        PlainCellValue::String(s) => {
            buf.push(VT_STRING);
            buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
            buf.extend_from_slice(s.as_bytes());
        }
        PlainCellValue::Binary(b) => {
            buf.push(VT_BLOB);
            buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
            buf.extend_from_slice(b);
        }
    }
    cell_crc = crc8_update(cell_crc, &buf[val_start..]);
    if let Some(ts) = ts_ms {
        buf.push(TAG_CELL_TIMESTAMP);
        let ts_bytes = ts.to_le_bytes();
        buf.extend_from_slice(&ts_bytes);
        cell_crc = crc8_update(cell_crc, &ts_bytes);
    }
    buf.extend_from_slice(&[TAG_CELL_CHECKSUM, cell_crc]);
    cell_crc
}

/// Encode a PlainBuffer row (primary keys and optional attribute columns).
pub fn encode_plain_buffer_row(
    pks: &[(&str, PlainCellValue)],
    attrs: &[(&str, PlainCellValue)],
    ts_ms: Option<i64>,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(&PLAIN_BUFFER_HEADER.to_le_bytes());
    let mut row_crc: u8 = 0;
    for (tag, cells, cell_ts) in [(TAG_ROW_PK, pks, None), (TAG_ROW_DATA, attrs, ts_ms)] {
        if !cells.is_empty() {
            buf.push(tag);
            for (name, val) in cells {
                let c = encode_plain_cell(&mut buf, name, val, cell_ts);
                row_crc = crc8_update(row_crc, &[c]);
            }
        }
    }
    row_crc = crc8_update(row_crc, &[0]);
    buf.extend_from_slice(&[TAG_ROW_CHECKSUM, row_crc]);
    buf
}

/// Encode timeseries `fields_map` in PlainBuffer format.
pub fn encode_timeseries_fields_map(fields: &[(&str, PlainCellValue)]) -> Vec<u8> {
    encode_plain_buffer_row(&[], fields, None)
}

/// Timeseries metadata update mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MetaUpdateMode {
    #[default]
    MumNormal = 0,
    MumIgnore = 1,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimeseriesKey {
    #[prost(string, optional, tag = "1")]
    pub measurement: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub source: Option<String>,
    #[prost(btree_map = "string, string", tag = "3")]
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimeseriesRow {
    #[prost(message, optional, tag = "1")]
    pub timeseries_key: Option<TimeseriesKey>,
    #[prost(int64, optional, tag = "2")]
    pub time_in_us: Option<i64>,
    #[prost(bytes = "vec", optional, tag = "3")]
    pub fields_map: Option<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimeseriesProtoBufferRows {
    #[prost(message, repeated, tag = "1")]
    pub rows: Vec<TimeseriesRow>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TimeseriesRows {
    #[prost(int32, tag = "1")]
    pub r#type: i32,
    #[prost(bytes = "vec", tag = "2")]
    pub rows_data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PutTimeseriesDataRequest {
    #[prost(string, tag = "1")]
    pub table_name: String,
    #[prost(message, optional, tag = "2")]
    pub rows_data: Option<TimeseriesRows>,
    #[prost(int32, optional, tag = "3")]
    pub meta_update_mode: Option<i32>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FailedRowResult {
    #[prost(int32, tag = "1")]
    pub index: i32,
    #[prost(string, optional, tag = "2")]
    pub error_code: Option<String>,
    #[prost(string, optional, tag = "3")]
    pub error_message: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PutTimeseriesDataResponse {
    #[prost(message, repeated, tag = "1")]
    pub failed_rows: Vec<FailedRowResult>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Condition {
    #[prost(int32, tag = "1")]
    pub row_existence: i32,
}

#[derive(Clone, PartialEq, Message)]
pub struct RowInBatchWriteRowRequest {
    #[prost(int32, tag = "1")]
    pub r#type: i32,
    #[prost(bytes = "vec", tag = "2")]
    pub row_change: Vec<u8>,
    #[prost(message, optional, tag = "3")]
    pub condition: Option<Condition>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TableInBatchWriteRowRequest {
    #[prost(string, tag = "1")]
    pub table_name: String,
    #[prost(message, repeated, tag = "2")]
    pub rows: Vec<RowInBatchWriteRowRequest>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchWriteRowRequest {
    #[prost(message, repeated, tag = "1")]
    pub tables: Vec<TableInBatchWriteRowRequest>,
}

#[derive(Clone, PartialEq, Message)]
pub struct OtsError {
    #[prost(string, tag = "1")]
    pub code: String,
    #[prost(string, optional, tag = "2")]
    pub message: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct RowInBatchWriteRowResponse {
    #[prost(bool, tag = "1")]
    pub is_ok: bool,
    #[prost(message, optional, tag = "2")]
    pub error: Option<OtsError>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TableInBatchWriteRowResponse {
    #[prost(string, tag = "1")]
    pub table_name: String,
    #[prost(message, repeated, tag = "2")]
    pub rows: Vec<RowInBatchWriteRowResponse>,
}

#[derive(Clone, PartialEq, Message)]
pub struct BatchWriteRowResponse {
    #[prost(message, repeated, tag = "1")]
    pub tables: Vec<TableInBatchWriteRowResponse>,
}

pub fn decode_put_timeseries_request(
    bytes: &[u8],
) -> std::result::Result<PutTimeseriesDataRequest, String> {
    PutTimeseriesDataRequest::decode(bytes).map_err(|e| format!("protobuf decode failed: {e}"))
}

pub fn decode_timeseries_rows(bytes: &[u8]) -> std::result::Result<Vec<TimeseriesRow>, String> {
    TimeseriesProtoBufferRows::decode(bytes)
        .map(|p| p.rows)
        .map_err(|e| format!("protobuf decode failed: {e}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TimeseriesFieldType {
    #[default]
    Auto,
    Integer,
    Binary,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeseriesFieldMapping {
    pub column: String,
    pub value: String,
    pub field_type: TimeseriesFieldType,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeseriesConfig {
    pub measurement: String,
    pub data_source: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub fields: Vec<TimeseriesFieldMapping>,
    pub timestamp: Option<String>,
    pub meta_update_model: MetaUpdateMode,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OtsTimeseriesRow {
    pub measurement: String,
    pub data_source: Option<String>,
    pub tags: BTreeMap<String, String>,
    pub time_in_us: i64,
    pub fields: Vec<(String, PlainCellValue)>,
}

pub fn validate_timeseries_config(cfg: &TimeseriesConfig) -> Result<()> {
    if cfg.measurement.trim().is_empty() || cfg.fields.is_empty() {
        return Err(ConnectorError::Dispatch(
            "tablestore measurement and fields must not be empty".into(),
        ));
    }
    for f in &cfg.fields {
        if f.column.trim().is_empty() || f.value.is_empty() {
            return Err(ConnectorError::Dispatch(format!(
                "tablestore field {:?} requires non-empty column and value",
                f.column
            )));
        }
    }
    Ok(())
}

fn resolve_template_value(tmpl: &str, topic: &str, payload: &Value, millis: i64) -> Value {
    let Some(inner) = tmpl.strip_prefix("${").and_then(|s| s.strip_suffix('}')) else {
        return Value::String(tmpl.to_string());
    };
    match inner {
        "client_id" => Value::String(
            payload
                .get("client_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .into(),
        ),
        "topic" => Value::String(topic.into()),
        "timestamp" => Value::Number(millis.into()),
        _ => inner
            .strip_prefix("payload.")
            .filter(|p| !p.is_empty())
            .map_or_else(
                || Value::String(tmpl.to_string()),
                |p| {
                    p.split('.')
                        .try_fold(payload, |c, s| c.get(s))
                        .cloned()
                        .unwrap_or(Value::Null)
                },
            ),
    }
}

fn resolve_ts_field(
    f: &TimeseriesFieldMapping,
    raw: Value,
) -> Result<Option<(String, PlainCellValue)>> {
    let col = &f.column;
    let cell = match f.field_type {
        TimeseriesFieldType::Binary => {
            let text = raw.as_str().ok_or_else(|| {
                ConnectorError::Dispatch(format!("tablestore field {col:?} needs base64"))
            })?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(text)
                .map_err(|e| {
                    ConnectorError::Dispatch(format!(
                        "tablestore field {col:?} invalid base64: {e}"
                    ))
                })?;
            Some(PlainCellValue::Binary(bytes))
        }
        TimeseriesFieldType::Integer => {
            let iv = raw
                .as_i64()
                .or_else(|| {
                    raw.as_f64()
                        .filter(|v| {
                            v.fract() == 0.0 && *v >= i64::MIN as f64 && *v <= i64::MAX as f64
                        })
                        .map(|v| v as i64)
                })
                .ok_or_else(|| {
                    ConnectorError::Dispatch(format!("tablestore field {col:?} needs integer"))
                })?;
            Some(PlainCellValue::Integer(iv))
        }
        TimeseriesFieldType::Auto => json_to_plain_cell(&raw),
    };
    Ok(cell.map(|c| (col.clone(), c)))
}

/// Resolve one MQTT event into an `OtsTimeseriesRow`.
pub fn resolve_timeseries_row(
    cfg: &TimeseriesConfig,
    topic: &str,
    payload: &Value,
    millis: i64,
) -> Result<OtsTimeseriesRow> {
    let res = |t: &str| resolve_template_value(t, topic, payload, millis);
    let as_str = |v: Value| match v {
        Value::Null => String::new(),
        Value::String(s) => s,
        other => other.to_string(),
    };
    let measurement = as_str(res(&cfg.measurement));
    let data_source = cfg
        .data_source
        .as_deref()
        .map(|t| as_str(res(t)))
        .filter(|s| !s.is_empty());
    let tags = cfg
        .tags
        .iter()
        .map(|(k, v)| (k.clone(), as_str(res(v))))
        .collect();
    let default_us = millis.saturating_mul(1_000);
    let time_in_us = match cfg.timestamp.as_deref().map(str::trim) {
        None | Some("") | Some("now") | Some("${timestamp}") => default_us,
        Some(expr) => match res(expr) {
            Value::Number(n) => n.as_i64().unwrap_or(default_us),
            Value::String(s) => s.trim().parse::<i64>().unwrap_or(default_us),
            _ => default_us,
        },
    };
    let mut fields = Vec::with_capacity(cfg.fields.len());
    for f in &cfg.fields {
        if let Some(pair) = resolve_ts_field(f, res(&f.value))? {
            fields.push(pair);
        }
    }
    Ok(OtsTimeseriesRow {
        measurement,
        data_source,
        tags,
        time_in_us,
        fields,
    })
}

/// Encode a `PutTimeseriesDataRequest` into Protobuf bytes.
pub fn encode_put_timeseries_request(
    table: &str,
    rows: &[OtsTimeseriesRow],
    mode: MetaUpdateMode,
) -> Vec<u8> {
    let pb_rows = rows
        .iter()
        .map(|r| {
            let refs: Vec<(&str, PlainCellValue)> = r
                .fields
                .iter()
                .map(|(k, v)| (k.as_str(), v.clone()))
                .collect();
            TimeseriesRow {
                timeseries_key: Some(TimeseriesKey {
                    measurement: Some(r.measurement.clone()),
                    source: r.data_source.clone(),
                    tags: r.tags.clone(),
                }),
                time_in_us: Some(r.time_in_us),
                fields_map: Some(encode_timeseries_fields_map(&refs)),
            }
        })
        .collect();
    let inner = TimeseriesProtoBufferRows { rows: pb_rows }.encode_to_vec();
    PutTimeseriesDataRequest {
        table_name: table.to_string(),
        rows_data: Some(TimeseriesRows {
            r#type: ROWS_SERIALIZE_PROTO_BUFFER,
            rows_data: inner,
        }),
        meta_update_mode: Some(mode as i32),
    }
    .encode_to_vec()
}

fn map_ots_val(val: &OtsValue) -> PlainCellValue {
    match val {
        OtsValue::String(s) => PlainCellValue::String(s.clone()),
        OtsValue::Integer(i) => PlainCellValue::Integer(*i),
        OtsValue::Double(d) => PlainCellValue::Double(*d),
        OtsValue::Boolean(b) => PlainCellValue::Boolean(*b),
        OtsValue::Binary(b) => PlainCellValue::Binary(b.clone()),
    }
}

/// Encode a `BatchWriteRowRequest` into Protobuf bytes using PlainBuffer rows.
pub fn encode_batch_write_request(table: &str, rows: &[OtsRow]) -> Vec<u8> {
    let pb_rows = rows
        .iter()
        .map(|r| {
            let pks: Vec<_> = r
                .primary_keys
                .iter()
                .map(|(k, v)| (k.as_str(), map_ots_val(v)))
                .collect();
            let attrs: Vec<_> = r
                .attributes
                .iter()
                .map(|(k, v)| (k.as_str(), map_ots_val(v)))
                .collect();
            RowInBatchWriteRowRequest {
                r#type: OP_PUT,
                row_change: encode_plain_buffer_row(&pks, &attrs, Some(r.timestamp_ms)),
                condition: Some(Condition {
                    row_existence: ROW_EXISTENCE_IGNORE,
                }),
            }
        })
        .collect();
    BatchWriteRowRequest {
        tables: vec![TableInBatchWriteRowRequest {
            table_name: table.to_string(),
            rows: pb_rows,
        }],
    }
    .encode_to_vec()
}

const TERMINAL_CODES: &[&str] = &[
    "OTSAuthFailed",
    "OTSParameterInvalid",
    "OTSObjectNotExist",
    "OTSConditionCheckFail",
];
const TRANSIENT_CODES: &[&str] = &[
    "OTSServerBusy",
    "OTSTimeout",
    "OTSRowOperationConflict",
    "OTSTooFrequent",
];

/// Classify a non-2xx HTTP response (decoding Protobuf `Error` when present).
pub fn classify_ots_error_response(status: u16, body: &[u8]) -> ConnectorError {
    if let Ok(err) = OtsError::decode(body) {
        if !err.code.is_empty() {
            let msg = format!(
                "tablestore error {}: {}",
                err.code,
                err.message.unwrap_or_default()
            );
            if TERMINAL_CODES.contains(&err.code.as_str()) {
                return ConnectorError::Dispatch(msg);
            }
            if TRANSIENT_CODES.contains(&err.code.as_str()) {
                return ConnectorError::Connection(msg);
            }
        }
    }
    match status {
        429 | 500..=599 => ConnectorError::Connection(format!("tablestore answered {status}")),
        400..=499 => ConnectorError::Dispatch(format!("tablestore answered {status}")),
        _ => ConnectorError::Connection(format!("tablestore answered {status}")),
    }
}

async fn send_ots_protobuf<R: Message + Default>(
    client: &reqwest::Client,
    config: &TablestoreSinkConfig,
    sts_token: Option<&str>,
    timeout: Duration,
    path: &str,
    body: Vec<u8>,
) -> Result<R> {
    let date = format_ots_date(now_millis());
    let content_md5 = content_md5_b64(&body);
    let signed = sign_ots_request(
        path,
        &config.access_key_id,
        &config.access_key_secret,
        &config.instance_name,
        &date,
        &content_md5,
        sts_token,
    );
    let url = format!("{}{path}", config.endpoint.trim_end_matches('/'));
    let mut req = client
        .post(&url)
        .timeout(timeout)
        .header(reqwest::header::CONTENT_TYPE, OTS_PROTOBUF_CONTENT_TYPE);
    for (k, v) in [
        ("x-ots-apiversion", OTS_API_VERSION),
        ("x-ots-accesskeyid", config.access_key_id.as_str()),
        ("x-ots-instancename", config.instance_name.as_str()),
        ("x-ots-date", date.as_str()),
        ("x-ots-contentmd5", content_md5.as_str()),
        ("x-ots-signature", signed.signature.as_str()),
    ] {
        req = req.header(k, v);
    }
    if let Some(token) = &signed.sts_token {
        req = req.header("x-ots-ststoken", token);
    }
    let response = req
        .body(body)
        .send()
        .await
        .map_err(|e| ConnectorError::Connection(format!("tablestore write failed: {e}")))?;
    let status = response.status().as_u16();
    let bytes = response
        .bytes()
        .await
        .map_err(|e| ConnectorError::Connection(format!("tablestore read failed: {e}")))?;
    if !(200..=299).contains(&status) {
        return Err(classify_ots_error_response(status, &bytes));
    }
    R::decode(bytes.as_ref()).map_err(|e| {
        ConnectorError::Connection(format!("tablestore response is not valid protobuf: {e}"))
    })
}

fn collect_retryable(failures: impl Iterator<Item = (usize, String)>) -> Result<Vec<usize>> {
    let mut retryable = Vec::new();
    for (idx, code) in failures {
        if TERMINAL_CODES.contains(&code.as_str()) {
            return Err(ConnectorError::Dispatch(format!(
                "tablestore row {idx} failed terminally: {code}"
            )));
        }
        retryable.push(idx);
    }
    Ok(retryable)
}

/// Execute a wide-column `POST /BatchWriteRow` request and return failed row indices.
pub async fn execute_batch_write(
    client: &reqwest::Client,
    config: &TablestoreSinkConfig,
    sts_token: Option<&str>,
    timeout: Duration,
    table: &str,
    rows: &[OtsRow],
) -> Result<Vec<usize>> {
    let body = encode_batch_write_request(table, rows);
    let decoded: BatchWriteRowResponse = send_ots_protobuf(
        client,
        config,
        sts_token,
        timeout,
        BATCH_WRITE_ROW_PATH,
        body,
    )
    .await?;
    let table_resp = decoded
        .tables
        .first()
        .ok_or_else(|| ConnectorError::Connection("tablestore response misses tables[0]".into()))?;
    if table_resp.rows.len() != rows.len() {
        return Err(ConnectorError::Connection(format!(
            "tablestore response has {} rows for {} sent",
            table_resp.rows.len(),
            rows.len()
        )));
    }
    let errs = table_resp
        .rows
        .iter()
        .enumerate()
        .filter(|(_, r)| !r.is_ok)
        .map(|(i, r)| {
            (
                i,
                r.error
                    .as_ref()
                    .map_or("Unknown".into(), |e| e.code.clone()),
            )
        });
    collect_retryable(errs)
}

/// Execute a timeseries `POST /PutTimeseriesData` request and return failed row indices.
pub async fn execute_timeseries_write(
    client: &reqwest::Client,
    config: &TablestoreSinkConfig,
    sts_token: Option<&str>,
    timeout: Duration,
    table: &str,
    rows: &[OtsTimeseriesRow],
    meta_update_mode: MetaUpdateMode,
) -> Result<Vec<usize>> {
    let body = encode_put_timeseries_request(table, rows, meta_update_mode);
    let decoded: PutTimeseriesDataResponse = send_ots_protobuf(
        client,
        config,
        sts_token,
        timeout,
        PUT_TIMESERIES_DATA_PATH,
        body,
    )
    .await?;
    let errs = decoded.failed_rows.iter().filter_map(|f| {
        usize::try_from(f.index)
            .ok()
            .filter(|&i| i < rows.len())
            .map(|i| (i, f.error_code.clone().unwrap_or_else(|| "Unknown".into())))
    });
    collect_retryable(errs)
}
