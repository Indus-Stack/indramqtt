use std::collections::BTreeMap;
use std::sync::Arc;

use axum::{extract::State, http::StatusCode, routing::post, Router};
use broker_connectors::{ConnectorError, Sink};
use broker_connectors_enterprise::tablestore::{
    AttributeColumnMapping, AttributeColumnType, HttpTablestoreTransport, PrimaryKeyMapping,
    PrimaryKeyType, TablestoreSink, TablestoreSinkConfig,
};
use broker_connectors_enterprise::tablestore_ots::{
    canonical_string_to_sign, classify_ots_error_response, content_md5_b64, crc8,
    decode_put_timeseries_request, decode_timeseries_rows, encode_plain_buffer_row,
    encode_timeseries_fields_map, json_to_plain_cell, sign_ots_request, BatchWriteRowResponse,
    MetaUpdateMode, OtsError, PlainCellValue, PutTimeseriesDataResponse,
    RowInBatchWriteRowResponse, TableInBatchWriteRowResponse, TimeseriesConfig,
    TimeseriesFieldMapping, TimeseriesFieldType, OTS_PROTOBUF_CONTENT_TYPE, PLAIN_BUFFER_HEADER,
    TAG_CELL, TAG_CELL_CHECKSUM, TAG_CELL_NAME, TAG_CELL_VALUE, TAG_ROW_CHECKSUM, TAG_ROW_DATA,
    TAG_ROW_PK,
};
use broker_protocol::{QoS, Topic};
use bytes::Bytes;
use prost::Message;

#[test]
fn canonical_ots_signature_matches_known_hmac_sha1_vector() {
    let md5_empty = content_md5_b64(b"");
    assert_eq!(md5_empty, "1B2M2Y8AsgTpgAmY7PhCfg==");

    let date = "2026-12-09T12:00:00.000Z";
    let sts = canonical_string_to_sign(
        "/PutTimeseriesData",
        &[
            ("x-ots-instancename", "inst-1"),
            ("x-ots-date", date),
            ("x-ots-apiversion", "2015-12-31"),
            ("x-ots-accesskeyid", "ak-test"),
            ("x-ots-contentmd5", &md5_empty),
            ("x-ots-signature", "ignored"),
        ],
    );
    assert_eq!(
        sts,
        "/PutTimeseriesData\nPOST\n\n\
         x-ots-accesskeyid:ak-test\n\
         x-ots-apiversion:2015-12-31\n\
         x-ots-contentmd5:1B2M2Y8AsgTpgAmY7PhCfg==\n\
         x-ots-date:2026-12-09T12:00:00.000Z\n\
         x-ots-instancename:inst-1\n"
    );

    let signed = sign_ots_request(
        "/PutTimeseriesData",
        "ak-test",
        "secret-key",
        "inst-1",
        date,
        &md5_empty,
        None,
    );
    assert_eq!(signed.signature, "cMYoZi3FXrJLqxLaRXfqzPO5ATI=");
}

#[test]
fn plain_buffer_and_crc8_produce_valid_frames() {
    assert_eq!(crc8(b"hello"), 0x92);

    assert_eq!(
        json_to_plain_cell(&serde_json::json!(null)),
        None,
        "null fields must be omitted"
    );
    assert_eq!(
        json_to_plain_cell(&serde_json::json!({"nested": [1, 2]})),
        Some(PlainCellValue::String("{\"nested\":[1,2]}".to_string()))
    );

    let frame = encode_plain_buffer_row(
        &[("pk1", PlainCellValue::String("dev-1".to_string()))],
        &[
            ("temp", PlainCellValue::Double(23.5)),
            ("ok", PlainCellValue::Boolean(true)),
            ("count", PlainCellValue::Integer(42)),
        ],
        Some(1_700_000_000_000),
    );
    assert_eq!(&frame[0..4], &PLAIN_BUFFER_HEADER.to_le_bytes());
    assert!(frame.contains(&TAG_ROW_PK));
    assert!(frame.contains(&TAG_ROW_DATA));
    assert!(frame.contains(&TAG_CELL));
    assert!(frame.contains(&TAG_CELL_NAME));
    assert!(frame.contains(&TAG_CELL_VALUE));
    assert!(frame.contains(&TAG_CELL_CHECKSUM));
    assert_eq!(frame[frame.len() - 2], TAG_ROW_CHECKSUM);

    let ts_fields = encode_timeseries_fields_map(&[("temp", PlainCellValue::Double(21.0))]);
    assert_eq!(&ts_fields[0..4], &PLAIN_BUFFER_HEADER.to_le_bytes());
    assert_eq!(ts_fields[4], TAG_ROW_DATA);
    assert_eq!(ts_fields[5], TAG_CELL);
    assert_eq!(ts_fields[ts_fields.len() - 2], TAG_ROW_CHECKSUM);
}

#[test]
fn error_classification_distinguishes_terminal_and_transient() {
    for code in ["OTSAuthFailed", "OTSParameterInvalid", "OTSObjectNotExist"] {
        let body = OtsError {
            code: code.to_string(),
            message: Some("bad".to_string()),
        }
        .encode_to_vec();
        let err = classify_ots_error_response(403, &body);
        assert!(
            matches!(err, ConnectorError::Dispatch(_)),
            "{code} must be terminal Dispatch, got {err:?}"
        );
    }

    for code in ["OTSServerBusy", "OTSTimeout", "OTSRowOperationConflict"] {
        let body = OtsError {
            code: code.to_string(),
            message: Some("retry".to_string()),
        }
        .encode_to_vec();
        let err = classify_ots_error_response(503, &body);
        assert!(
            matches!(err, ConnectorError::Connection(_)),
            "{code} must be transient Connection, got {err:?}"
        );
    }

    assert!(matches!(
        classify_ots_error_response(400, b"not-protobuf"),
        ConnectorError::Dispatch(_)
    ));
    assert!(matches!(
        classify_ots_error_response(502, b"not-protobuf"),
        ConnectorError::Connection(_)
    ));
}

#[tokio::test]
async fn put_timeseries_data_posts_protobuf_and_ots_headers() {
    #[derive(Default)]
    struct Captured {
        calls: parking_lot::Mutex<Vec<CapturedReq>>,
    }
    struct CapturedReq {
        path: String,
        content_type: Option<String>,
        ak: Option<String>,
        sig: Option<String>,
        md5: Option<String>,
        date: Option<String>,
        sts: Option<String>,
        body: Vec<u8>,
    }

    async fn handler(
        headers: axum::http::HeaderMap,
        uri: axum::http::Uri,
        State(state): State<Arc<Captured>>,
        body: Bytes,
    ) -> (StatusCode, Vec<u8>) {
        let h = |k: &str| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        state.calls.lock().push(CapturedReq {
            path: uri.path().to_string(),
            content_type: h("content-type"),
            ak: h("x-ots-accesskeyid"),
            sig: h("x-ots-signature"),
            md5: h("x-ots-contentmd5"),
            date: h("x-ots-date"),
            sts: h("x-ots-ststoken"),
            body: body.to_vec(),
        });
        let resp = PutTimeseriesDataResponse {
            failed_rows: Vec::new(),
        };
        (StatusCode::OK, resp.encode_to_vec())
    }

    let captured = Arc::new(Captured::default());
    let app = Router::new().route(
        "/PutTimeseriesData",
        post({
            let captured = captured.clone();
            move |headers, uri, body| {
                let captured = captured.clone();
                async move { handler(headers, uri, State(captured), body).await }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });

    let config = TablestoreSinkConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        instance_name: "ts-inst".to_string(),
        table_name: "ts_metrics".to_string(),
        access_key_id: "ak-ts".to_string(),
        access_key_secret: "sk-ts".to_string(),
        primary_keys: Vec::new(),
        attribute_columns: Vec::new(),
        measurement: "cpu".to_string(),
        batch_size: Some(1),
        buffer_capacity: Some(100),
        linger_ms: Some(0),
        timeout_ms: Some(2000),
    };
    let mut tags = BTreeMap::new();
    tags.insert("host".to_string(), "${client_id}".to_string());
    let ts_cfg = TimeseriesConfig {
        measurement: "cpu".to_string(),
        data_source: Some("${topic}".to_string()),
        tags,
        fields: vec![
            TimeseriesFieldMapping {
                column: "usage".to_string(),
                value: "${payload.usage}".to_string(),
                field_type: TimeseriesFieldType::Auto,
            },
            TimeseriesFieldMapping {
                column: "meta".to_string(),
                value: "${payload.meta}".to_string(),
                field_type: TimeseriesFieldType::Auto,
            },
        ],
        timestamp: None,
        meta_update_model: MetaUpdateMode::MumIgnore,
    };

    let transport = Arc::new(
        HttpTablestoreTransport::new_timeseries(
            &config,
            reqwest::Client::new(),
            Some("sts-tok".to_string()),
        )
        .expect("transport"),
    );
    let sink = TablestoreSink::new_timeseries(config, ts_cfg, transport).expect("sink");
    sink.send(
        &Topic::new("edge/node1").expect("topic"),
        &Bytes::from_static(br#"{"client_id":"n1","usage":73.5,"meta":{"zone":"a"}}"#),
        QoS::AtMostOnce,
    )
    .await
    .expect("send");

    let calls = captured.calls.lock();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].path, "/PutTimeseriesData");
    assert_eq!(
        calls[0].content_type.as_deref(),
        Some(OTS_PROTOBUF_CONTENT_TYPE)
    );
    assert_eq!(calls[0].ak.as_deref(), Some("ak-ts"));
    assert_eq!(calls[0].sts.as_deref(), Some("sts-tok"));
    let date = calls[0].date.as_deref().expect("x-ots-date");
    assert!(date.ends_with('Z') && date.contains('T'), "date={date}");
    let md5 = calls[0].md5.as_deref().expect("x-ots-contentmd5");
    assert_eq!(md5, content_md5_b64(&calls[0].body));
    let expected_sig = sign_ots_request(
        "/PutTimeseriesData",
        "ak-ts",
        "sk-ts",
        "ts-inst",
        date,
        md5,
        Some("sts-tok"),
    )
    .signature;
    assert_eq!(calls[0].sig.as_deref(), Some(expected_sig.as_str()));

    let req = decode_put_timeseries_request(&calls[0].body).expect("decode request");
    assert_eq!(req.table_name, "ts_metrics");
    assert_eq!(req.meta_update_mode, Some(1));
    let rows_wrapper = req.rows_data.expect("rows_data");
    assert_eq!(rows_wrapper.r#type, 2);
    let rows = decode_timeseries_rows(&rows_wrapper.rows_data).expect("decode rows");
    assert_eq!(rows.len(), 1);
    let key = rows[0].timeseries_key.as_ref().expect("timeseries_key");
    assert_eq!(key.measurement.as_deref(), Some("cpu"));
    assert_eq!(key.source.as_deref(), Some("edge/node1"));
    assert_eq!(key.tags.get("host").map(String::as_str), Some("n1"));
    let fields_map = rows[0].fields_map.as_ref().expect("fields_map");
    assert_eq!(&fields_map[0..4], &PLAIN_BUFFER_HEADER.to_le_bytes());

    server.abort();
}

#[tokio::test]
async fn batch_write_row_sends_sts_token_header() {
    type CapturedCall = (Option<String>, Option<String>, Option<String>, Vec<u8>);
    #[derive(Default)]
    struct Captured {
        calls: parking_lot::Mutex<Vec<CapturedCall>>,
    }

    async fn handler(
        headers: axum::http::HeaderMap,
        State(state): State<Arc<Captured>>,
        body: Bytes,
    ) -> (StatusCode, Vec<u8>) {
        let h = |k: &str| {
            headers
                .get(k)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        state.calls.lock().push((
            h("x-ots-ststoken"),
            h("x-ots-date"),
            h("x-ots-signature"),
            body.to_vec(),
        ));
        let resp = BatchWriteRowResponse {
            tables: vec![TableInBatchWriteRowResponse {
                table_name: "wide_tbl".to_string(),
                rows: vec![RowInBatchWriteRowResponse {
                    is_ok: true,
                    error: None,
                }],
            }],
        };
        (StatusCode::OK, resp.encode_to_vec())
    }

    let captured = Arc::new(Captured::default());
    let app = Router::new().route(
        "/BatchWriteRow",
        post({
            let captured = captured.clone();
            move |headers, body| {
                let captured = captured.clone();
                async move { handler(headers, State(captured), body).await }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve");
    });

    let config = TablestoreSinkConfig {
        endpoint: format!("http://127.0.0.1:{port}"),
        instance_name: "wc-inst".to_string(),
        table_name: "wide_tbl".to_string(),
        access_key_id: "ak-wc".to_string(),
        access_key_secret: "sk-wc".to_string(),
        primary_keys: vec![PrimaryKeyMapping {
            name: "id".to_string(),
            source: "${client_id}".to_string(),
            data_type: PrimaryKeyType::String,
        }],
        attribute_columns: vec![AttributeColumnMapping {
            name: "val".to_string(),
            source: "${payload.val}".to_string(),
            data_type: AttributeColumnType::Integer,
        }],
        measurement: "wide_tbl".to_string(),
        batch_size: Some(1),
        buffer_capacity: Some(100),
        linger_ms: Some(0),
        timeout_ms: Some(2000),
    };

    let transport = Arc::new(
        HttpTablestoreTransport::new(&config, reqwest::Client::new())
            .expect("transport")
            .with_sts_token(Some("sts-wide-tok".to_string())),
    );
    let sink = TablestoreSink::new(config, transport).expect("sink");
    sink.send(
        &Topic::new("sensors/wc").expect("topic"),
        &Bytes::from_static(br#"{"client_id":"d1","val":42}"#),
        QoS::AtMostOnce,
    )
    .await
    .expect("send");

    let calls = captured.calls.lock();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.as_deref(), Some("sts-wide-tok"));
    let date = calls[0].1.as_deref().expect("x-ots-date");
    let md5 = content_md5_b64(&calls[0].3);
    let expected_sig = sign_ots_request(
        "/BatchWriteRow",
        "ak-wc",
        "sk-wc",
        "wc-inst",
        date,
        &md5,
        Some("sts-wide-tok"),
    )
    .signature;
    assert_eq!(calls[0].2.as_deref(), Some(expected_sig.as_str()));

    server.abort();
}
