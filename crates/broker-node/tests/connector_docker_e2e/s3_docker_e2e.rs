//! CN-12: Amazon S3 / MinIO connector Docker E2E against
//! `minio/minio:RELEASE.2024-11-07T00-52-20Z`.

use std::time::Duration;

use ring::{digest, hmac};
use serde_json::json;

use crate::support::{
    action_diagnostics, create_action, create_connector, create_rule, mqtt_publish_qos1_batch,
    probe_connector, start_broker, target_host, target_port, telemetry_messages, wait_for_tcp,
    wait_until, DockerGuard, DELIVERY_TIMEOUT, MESSAGE_COUNT, READY_TIMEOUT,
};

const IMAGE: &str = "pgsty/minio:RELEASE.2026-08-04T00-00-00Z";
const ACCESS_KEY: &str = "indraadmin";
const SECRET_KEY: &str = "indrapass";
const REGION: &str = "us-east-1";
const BUCKET: &str = "telemetry";

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let k = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&k, data).as_ref().to_vec()
}

/// Sends a SigV4-signed path-style S3 request to MinIO using `ring` + `reqwest`.
async fn s3_signed_request(
    http: &reqwest::Client,
    method: reqwest::Method,
    host: &str,
    port: u16,
    path: &str,
    query: &str,
) -> reqwest::Response {
    let now = time::OffsetDateTime::now_utc();
    let amz_date = format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        now.year(),
        now.month() as u8,
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    );
    let date_stamp = &amz_date[..8];
    let payload_hash = hex_lower(digest::digest(&digest::SHA256, b"").as_ref());
    let host_header = format!("{host}:{port}");
    let canonical_headers =
        format!("host:{host_header}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_request = format!(
        "{}\n{path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
        method.as_str()
    );
    let scope = format!("{date_stamp}/{REGION}/s3/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex_lower(digest::digest(&digest::SHA256, canonical_request.as_bytes()).as_ref())
    );
    let k_date = hmac_sha256(
        format!("AWS4{SECRET_KEY}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, REGION.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );
    let url = if query.is_empty() {
        format!("http://{host_header}{path}")
    } else {
        format!("http://{host_header}{path}?{query}")
    };
    http.request(method, url)
        .header("x-amz-date", amz_date)
        .header("x-amz-content-sha256", payload_hash)
        .header("Authorization", auth)
        .send()
        .await
        .expect("s3 signed request")
}

fn extract_xml_keys(xml: &str) -> Vec<String> {
    let mut keys = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Key>") {
        let after = &rest[start + 5..];
        let Some(end) = after.find("</Key>") else {
            break;
        };
        keys.push(after[..end].to_string());
        rest = &after[end + 6..];
    }
    keys
}

#[tokio::test]
#[ignore = "requires live Docker containers"]
async fn cn12_s3_minio_docker_e2e() {
    let host = target_host();
    let port = target_port("E2E_MINIO_PORT", 19000);
    let port_map = format!("{port}:9000");
    let _guard = DockerGuard::start_with_cmd(
        "indra-e2e-minio",
        IMAGE,
        &[
            "-p",
            &port_map,
            "-e",
            "MINIO_ROOT_USER=indraadmin",
            "-e",
            "MINIO_ROOT_PASSWORD=indrapass",
        ],
        &["server", "/data"],
    );
    wait_for_tcp(&host, port, READY_TIMEOUT).await;

    let endpoint = format!("http://{host}:{port}");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("http client");

    wait_until("minio live", READY_TIMEOUT, || async {
        http.get(format!("{endpoint}/minio/health/live"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    })
    .await;

    // Ensure bucket exists (200 created or 409 already owned by you).
    let put_bucket = s3_signed_request(
        &http,
        reqwest::Method::PUT,
        &host,
        port,
        &format!("/{BUCKET}"),
        "",
    )
    .await;
    assert!(
        put_bucket.status().is_success() || put_bucket.status().as_u16() == 409,
        "create bucket failed: {}",
        put_bucket.status()
    );

    let (mut broker, api) = start_broker("cn12-s3-e2e").await;

    let (st_ok, body_ok) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "s3",
            "endpoint": endpoint,
            "region": REGION,
            "access_key_id": ACCESS_KEY,
            "secret_access_key": SECRET_KEY,
        }),
    )
    .await;
    assert_eq!(st_ok, 204, "expected 204 probe ok, got {st_ok}: {body_ok}");

    let (st_bad, _) = probe_connector(
        &api,
        broker.api_port(),
        json!({
            "type": "s3",
            "endpoint": endpoint,
            "region": REGION,
            "access_key_id": ACCESS_KEY,
            "secret_access_key": "wrong-secret",
        }),
    )
    .await;
    assert!(
        (400..600).contains(&st_bad),
        "expected error status for wrong secret key, got {st_bad}"
    );

    create_connector(
        &api,
        broker.api_port(),
        json!({
            "name": "cn12-s3-conn",
            "type": "s3",
            "endpoint": endpoint,
            "region": REGION,
            "access_key_id": ACCESS_KEY,
            "secret_access_key": SECRET_KEY,
        }),
    )
    .await;
    let action_id = create_action(
        &api,
        broker.api_port(),
        json!({
            "name": "cn12-s3-act",
            "type": "s3",
            "connector": "cn12-s3-conn",
            "bucket": BUCKET,
            "key": "cn12/${seq}.json",
            "mode": "direct",
            "content": r#"{"clientid":"${clientid}","temp":${temp},"note":"${note}"}"#,
        }),
    )
    .await;
    create_rule(
        &api,
        broker.api_port(),
        "cn12-s3-rule",
        r#"SELECT clientid, payload.seq AS seq, payload.temp AS temp, payload.note AS note FROM "e2e/cn12/#""#,
        &action_id,
    )
    .await;

    let messages = telemetry_messages("e2e/cn12");
    mqtt_publish_qos1_batch(broker.mqtt_port(), "cn12-pub", &messages).await;

    let deadline = tokio::time::Instant::now() + DELIVERY_TIMEOUT;
    let keys = loop {
        let resp = s3_signed_request(
            &http,
            reqwest::Method::GET,
            &host,
            port,
            &format!("/{BUCKET}"),
            "list-type=2&prefix=cn12%2F",
        )
        .await;
        let status = resp.status();
        let xml = resp.text().await.unwrap_or_default();
        let found = extract_xml_keys(&xml);
        if found.len() >= MESSAGE_COUNT {
            break found;
        }
        if tokio::time::Instant::now() >= deadline {
            let diag = action_diagnostics(&api, broker.api_port(), &action_id).await;
            let preview: String = xml.chars().take(300).collect();
            panic!(
                "timed out waiting for 20 s3 objects in minio (got {}, list_status={status}, list_body={preview:?}); {diag}",
                found.len()
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };

    assert_eq!(keys.len(), MESSAGE_COUNT, "expected 20 S3 objects in MinIO");
    let obj_resp = s3_signed_request(
        &http,
        reqwest::Method::GET,
        &host,
        port,
        &format!("/{BUCKET}/{}", keys[0]),
        "",
    )
    .await;
    assert!(obj_resp.status().is_success(), "get s3 object failed");
    let obj_body = obj_resp.text().await.expect("s3 object body");
    assert!(
        obj_body.contains("cn12-pub") && obj_body.contains("20.5") && obj_body.contains("O'Reilly"),
        "expected clientid, temp=20.5, and apostrophe note in S3 object: {obj_body}"
    );

    broker.stop();
}
