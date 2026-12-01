use super::*;

#[tokio::test]
async fn removed_schema_registry_routes_return_404() {
    // W3-37 owns `GET+POST /schema_registry` and
    // `DELETE /schema_registry/:name`. MV-15 owns the validation
    // list, create, replace and detail reads as honest markers; the
    // per-validation metrics sub-route stays removed.
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, body) = server.get_auth("/api/v5/schema_validations", &token).await;
    assert_eq!(
        status, 200,
        "honest route GET /schema_validations must be 200"
    );
    assert_eq!(body, json!([]));
    for path in ["/api/v5/schema_validations/validation/x/metrics"] {
        let (status, _) = server.get_auth(path, &token).await;
        assert_eq!(status, 404, "removed route {path} must be 404");
    }
}

#[tokio::test]
async fn schema_registry_list_create_delete_round_trip() {
    // W3-37 broker test. Create one schema. List shows it.
    // Duplicate create fails. Delete works. Second delete is 404.
    // Each step uses the HTTP router. No step touches the store directly.
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    // Empty registry returns an empty page.
    let (status, body) = server.get_auth("/api/v5/schema_registry", &token).await;
    assert_eq!(status, 200);
    assert_eq!(body, json!([]));
    assert_eq!(body.as_array().map(Vec::len), Some(0));
    // Unknown query keys are ignored.
    let (status, _) = server
        .get_auth("/api/v5/schema_registry?unknown=param", &token)
        .await;
    assert_eq!(status, 200);
    // Bad kind fails with the documented shape.
    let (status, body) = server
        .post_auth(
            "/api/v5/schema_registry",
            json!({
                "name": "bad-kind",
                "type": "nope",
                "schema": {"type": "object"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(body["code"], json!("BAD_REQUEST"));
    // Bad shape fails with the documented shape.
    let (status, body) = server
        .post_auth(
            "/api/v5/schema_registry",
            json!({
                "name": "bad-shape",
                "type": "json",
                "schema": {"foo": 1},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(body["code"], json!("BAD_REQUEST"));
    // Create one schema.
    let (status, body) = server
        .post_auth(
            "/api/v5/schema_registry",
            json!({
                "name": "w3-37-schema",
                "type": "json",
                "description": "temp reading",
                "schema": {"type": "object", "properties": {"temp": {"type": "number"}}},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    assert_eq!(body["name"], json!("w3-37-schema"));
    assert_eq!(body["type"], json!("json"));
    // List shows it with paging metadata.
    let (status, body) = server.get_auth("/api/v5/schema_registry", &token).await;
    assert_eq!(status, 200);
    assert_eq!(body.as_array().map(Vec::len), Some(1));
    let names: Vec<String> = body
        .as_array()
        .expect("list data is an array")
        .iter()
        .filter_map(|row| row.get("name").and_then(|v| v.as_str()).map(str::to_string))
        .collect();
    assert!(names.contains(&"w3-37-schema".to_string()));
    // Duplicate create fails cleanly.
    let (status, body) = server
        .post_auth(
            "/api/v5/schema_registry",
            json!({
                "name": "w3-37-schema",
                "type": "json",
                "schema": {"type": "object"},
            }),
            &token,
        )
        .await;
    assert_eq!(status, 400);
    assert_eq!(body["code"], json!("ALREADY_EXISTS"));
    // Delete works. Second delete is 404.
    let (status, _) = server
        .delete_auth("/api/v5/schema_registry/w3-37-schema", &token)
        .await;
    assert_eq!(status, 204);
    let (status, body) = server
        .delete_auth("/api/v5/schema_registry/w3-37-schema", &token)
        .await;
    assert_eq!(status, 404);
    assert_eq!(body["code"], json!("NOT_FOUND"));
    // Store is empty again.
    let (status, body) = server.get_auth("/api/v5/schema_registry", &token).await;
    assert_eq!(status, 200);
    assert_eq!(body.as_array().map(Vec::len), Some(0));
}

#[tokio::test]
async fn schema_registry_survives_restart() {
    // W3-37 persistence test. Register through the broker.
    // Reload the same dir. Read the schema back from the list.
    let dir = unique_data_dir("w3-37-schemas");
    let registry = Arc::new(ConfigRegistry::load(&dir).expect("fresh data dir loads defaults"));
    let (server, _state) = TestServer::start_with_registry(Arc::clone(&registry)).await;
    let token = server.login_as_admin().await;
    let (status, _) = server
        .post_auth(
            "/api/v5/schema_registry",
            json!({
                "name": "restart-schema",
                "type": "avro",
                "schema": {
                    "type": "record",
                    "name": "Reading",
                    "fields": [{"name": "id", "type": "string"}],
                },
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    drop(server);
    drop(registry);
    let reloaded = Arc::new(ConfigRegistry::load(&dir).expect("reload data dir"));
    let (server, _state) = TestServer::start_with_registry(reloaded).await;
    let (status, body) = server
        .post(
            "/api/v5/login",
            json!({"username": "admin", "password": "Adm1n-test-pass!"}),
        )
        .await;
    assert_eq!(status, 200);
    let token = body["token"].as_str().expect("admin token").to_string();
    let (status, body) = server.get_auth("/api/v5/schema_registry", &token).await;
    assert_eq!(status, 200);
    assert_eq!(body.as_array().map(Vec::len), Some(1));
    let names: Vec<String> = body
        .as_array()
        .expect("list data is an array")
        .iter()
        .filter_map(|row| row.get("name").and_then(|v| v.as_str()).map(str::to_string))
        .collect();
    assert!(names.contains(&"restart-schema".to_string()));
    drop(server);
    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn ap05_schema_registry_source_field_and_single_read() {
    // AP-05: the registry accepts the documented `source` text and
    // serves the single read. Old `schema` bodies still pass.
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;
    let (status, created) = server
        .post_auth(
            "/api/v5/schema_registry",
            json!({
                "name": "ap05-schema",
                "type": "json",
                "source": "{\"type\": \"object\"}",
            }),
            &token,
        )
        .await;
    assert_eq!(status, 201);
    assert_eq!(created["source"], json!("{\"type\":\"object\"}"));
    let (status, read) = server
        .get_auth("/api/v5/schema_registry/ap05-schema", &token)
        .await;
    assert_eq!(status, 200);
    assert_eq!(read, created);
    let (status, missing) = server
        .get_auth("/api/v5/schema_registry/no-such", &token)
        .await;
    assert_eq!(status, 404);
    assert_eq!(missing["code"], json!("NOT_FOUND"));
    let (status, _) = server
        .delete_auth("/api/v5/schema_registry/ap05-schema", &token)
        .await;
    assert_eq!(status, 204);
}

#[tokio::test]
async fn schema_registry_put_and_bundle_lifecycle() {
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    // 1. Create a schema via POST
    let body = json!({
        "name": "test_schema_put",
        "type": "avro",
        "schema": {
            "type": "record",
            "name": "Init",
            "fields": [{"name": "val", "type": "int"}]
        }
    });
    let (status, created) = server
        .post_auth("/api/v5/schema_registry", body, &token)
        .await;
    assert_eq!(status, 201);
    assert_eq!(created["name"], json!("test_schema_put"));

    // 2. Update the schema via PUT /api/v5/schema_registry/:name
    let updated_body = json!({
        "name": "test_schema_put",
        "type": "avro",
        "schema": {
            "type": "record",
            "name": "Updated",
            "fields": [{"name": "val", "type": "long"}]
        }
    });
    let (status, updated) = server
        .put_auth(
            "/api/v5/schema_registry/test_schema_put",
            updated_body,
            &token,
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(updated["name"], json!("test_schema_put"));

    // 3. PUT for unknown schema returns 404
    let dummy_body = json!({
        "name": "nonexistent_schema",
        "type": "avro",
        "schema": {
            "type": "record",
            "name": "D",
            "fields": []
        }
    });
    let (status, _) = server
        .put_auth(
            "/api/v5/schema_registry/nonexistent_schema",
            dummy_body,
            &token,
        )
        .await;
    assert_eq!(status, 404);
}

fn create_test_tar_gz(files: &[(&str, &[u8])]) -> Vec<u8> {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write;

    let mut tar_bytes = Vec::new();
    for (path, data) in files {
        let mut header = [0u8; 512];
        let name_bytes = path.as_bytes();
        header[..name_bytes.len()].copy_from_slice(name_bytes);
        header[100..108].copy_from_slice(b"0000644\0");
        header[108..116].copy_from_slice(b"0000000\0");
        header[116..124].copy_from_slice(b"0000000\0");
        let size_str = format!("{:011o}\0", data.len());
        header[124..136].copy_from_slice(size_str.as_bytes());
        header[136..148].copy_from_slice(b"00000000000\0");
        header[156] = b'0';
        header[257..263].copy_from_slice(b"ustar\0");
        header[263..265].copy_from_slice(b"00");

        // checksum
        header[148..156].fill(b' ');
        let sum: u32 = header.iter().map(|&b| b as u32).sum();
        let chk_str = format!("{:06o}\0 ", sum);
        header[148..156].copy_from_slice(chk_str.as_bytes());

        tar_bytes.extend_from_slice(&header);
        tar_bytes.extend_from_slice(data);
        let rem = data.len() % 512;
        if rem > 0 {
            tar_bytes.resize(tar_bytes.len() + 512 - rem, 0);
        }
    }
    tar_bytes.resize(tar_bytes.len() + 1024, 0);

    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    gz.write_all(&tar_bytes).expect("write tar to gzip");
    gz.finish().expect("finish gzip")
}

async fn post_multipart(
    server: &TestServer,
    method: &str,
    path: &str,
    token: &str,
    fields: &[(&str, &str)],
    files: &[(&str, &str, &[u8])],
) -> (u16, serde_json::Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let boundary = "------------------------boundary987654321";
    let mut body = Vec::new();
    for (name, val) in fields {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{val}\r\n"
            )
            .as_bytes(),
        );
    }
    for (name, filename, data) in files {
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{filename}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(data);
        body.extend_from_slice(b"\r\n");
    }
    body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());

    let header = format!(
        "{method} {path} HTTP/1.0\r\nHost: test\r\nAuthorization: Bearer {token}\r\nContent-Type: multipart/form-data; boundary={boundary}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", server.port))
        .await
        .expect("connect");
    stream
        .write_all(header.as_bytes())
        .await
        .expect("write header");
    stream.write_all(&body).await.expect("write body");
    let mut resp_buf = Vec::new();
    stream.read_to_end(&mut resp_buf).await.expect("read resp");
    let text = String::from_utf8_lossy(&resp_buf);
    let (head, resp_body) = text.split_once("\r\n\r\n").unwrap_or(("", ""));
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.get(9..12))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let json_body: serde_json::Value =
        serde_json::from_str(resp_body).unwrap_or(serde_json::Value::Null);
    (status, json_body)
}

#[tokio::test]
async fn test_protobuf_bundle_multipart_crud_and_error_handling() {
    let (server, _state) = TestServer::start().await;
    let token = server.login_as_admin().await;

    let valid_proto =
        b"syntax = \"proto3\";\nmessage SensorReading { string id = 1; int32 temp = 2; }\n";
    let bundle_gz = create_test_tar_gz(&[("sensor.proto", valid_proto)]);

    // 18. POST with valid multipart form data -> 201 Created
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "sensor_proto"),
            ("root_proto_file", "sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &bundle_gz)],
    )
    .await;
    assert_eq!(status, 201);
    assert_eq!(res["name"], json!("sensor_proto"));

    // 19. POST with existing schema name -> 400 ALREADY_EXISTS
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "sensor_proto"),
            ("root_proto_file", "sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &bundle_gz)],
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(res["code"], json!("ALREADY_EXISTS"));

    // 20. POST with empty bundle -> 400 BAD_FORM_DATA
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[("name", "empty_proto"), ("root_proto_file", "sensor.proto")],
        &[("bundle", "bundle.tar.gz", b"")],
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(res["code"], json!("BAD_FORM_DATA"));

    // 21. POST without designated root proto file -> 400 BAD_FORM_DATA
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[("name", "no_root_proto")],
        &[("bundle", "bundle.tar.gz", &bundle_gz)],
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(res["code"], json!("BAD_FORM_DATA"));

    // 22. POST with multiple root proto files -> 400 BAD_FORM_DATA
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "multi_root_proto"),
            ("root_proto_file", "sensor.proto other.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &bundle_gz)],
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(res["code"], json!("BAD_FORM_DATA"));

    // 23. POST containing path traversal in file paths -> 400 BAD_FORM_DATA
    let traversal_file_gz = create_test_tar_gz(&[("../sensor.proto", valid_proto)]);
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "traversal_file"),
            ("root_proto_file", "../sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &traversal_file_gz)],
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(res["code"], json!("BAD_FORM_DATA"));

    // 24. POST containing path traversal in import statements -> 400 BAD_FORM_DATA
    let traversal_import =
        b"syntax = \"proto3\";\nimport \"../secret.proto\";\nmessage M { string id = 1; }\n";
    let traversal_import_gz = create_test_tar_gz(&[("sensor.proto", traversal_import)]);
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "traversal_import"),
            ("root_proto_file", "sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &traversal_import_gz)],
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(res["code"], json!("BAD_FORM_DATA"));

    // 25. POST with missing imported proto files -> 400 BAD_FORM_DATA
    let missing_import =
        b"syntax = \"proto3\";\nimport \"missing.proto\";\nmessage M { string id = 1; }\n";
    let missing_import_gz = create_test_tar_gz(&[("sensor.proto", missing_import)]);
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "missing_import"),
            ("root_proto_file", "sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &missing_import_gz)],
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(res["code"], json!("BAD_FORM_DATA"));

    // 26. POST with invalid proto syntax -> 400 BAD_FORM_DATA
    let invalid_syntax = b"syntax = \"proto3\";\nthis is invalid syntax !!!";
    let invalid_syntax_gz = create_test_tar_gz(&[("sensor.proto", invalid_syntax)]);
    let (status, res) = post_multipart(
        &server,
        "POST",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "invalid_syntax"),
            ("root_proto_file", "sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &invalid_syntax_gz)],
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(res["code"], json!("BAD_FORM_DATA"));

    // 27. PUT with valid multipart form data updates stored bundle -> 200 OK
    let updated_proto = b"syntax = \"proto3\";\nmessage SensorReading { string id = 1; int32 temp = 2; string location = 3; }\n";
    let updated_gz = create_test_tar_gz(&[("sensor.proto", updated_proto)]);
    let (status, res) = post_multipart(
        &server,
        "PUT",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "sensor_proto"),
            ("root_proto_file", "sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &updated_gz)],
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(res["name"], json!("sensor_proto"));

    // 28. PUT for unknown schema returns 404 NOT_FOUND
    let (status, res) = post_multipart(
        &server,
        "PUT",
        "/api/v5/schema_registry_protobuf/bundle",
        &token,
        &[
            ("name", "unknown_bundle"),
            ("root_proto_file", "sensor.proto"),
        ],
        &[("bundle", "bundle.tar.gz", &updated_gz)],
    )
    .await;
    assert_eq!(status, 404);
    assert_eq!(res["code"], json!("NOT_FOUND"));
}
