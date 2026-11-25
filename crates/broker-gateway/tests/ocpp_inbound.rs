use broker_gateway::ocpp::OcppGateway;
use serde_json::Value;
use std::time::{Duration, UNIX_EPOCH};

#[test]
fn test_boot_notification_pre_epoch_clock_fallback() {
    let gw = OcppGateway::new(300);
    let pre_epoch = UNIX_EPOCH - Duration::from_secs(100);
    let raw_frame = r#"[2,"msg-1","BootNotification",{"chargePointVendor":"IndraCharge","chargePointModel":"HyperCharger-350kW","firmwareVersion":"1.0.0"}]"#;

    let (topic, mqtt_payload, response) = gw
        .handle_inbound_message_at("cp-01", raw_frame, pre_epoch)
        .expect("handle boot notification");

    assert_eq!(topic, "ocpp/cp-01/up/BootNotification");

    let mqtt_json: Value = serde_json::from_slice(&mqtt_payload).expect("parse mqtt payload");
    assert_eq!(mqtt_json["charge_point_id"], "cp-01");
    assert_eq!(mqtt_json["action"], "BootNotification");
    assert_eq!(mqtt_json["timestamp"], "0");

    let resp_str = response.expect("response frame present");
    let resp_json: Value = serde_json::from_str(&resp_str).expect("parse response json");
    assert_eq!(
        resp_json,
        serde_json::json!([
            3,
            "msg-1",
            {
                "currentTime": "0",
                "interval": 300,
                "status": "Accepted"
            }
        ])
    );

    let state = gw
        .charge_point_state("cp-01")
        .expect("charge point state exists");
    assert_eq!(state.charge_point_id, "cp-01");
    assert_eq!(state.status, "Available");
    assert_eq!(state.last_heartbeat, 0);
    assert_eq!(state.vendor.as_deref(), Some("IndraCharge"));
    assert_eq!(state.model.as_deref(), Some("HyperCharger-350kW"));
    assert_eq!(state.firmware_version.as_deref(), Some("1.0.0"));
}

#[test]
fn test_heartbeat_pre_epoch_clock_fallback() {
    let gw = OcppGateway::new(300);
    let pre_epoch = UNIX_EPOCH - Duration::from_secs(50);

    let boot_frame = r#"[2,"msg-init","BootNotification",{"chargePointVendor":"IndraCharge","chargePointModel":"HyperCharger-350kW"}]"#;
    gw.handle_inbound_message_at("cp-02", boot_frame, pre_epoch)
        .expect("boot register");

    let heartbeat_frame = r#"[2,"msg-2","Heartbeat",{}]"#;
    let (topic, mqtt_payload, response) = gw
        .handle_inbound_message_at("cp-02", heartbeat_frame, pre_epoch)
        .expect("handle heartbeat");

    assert_eq!(topic, "ocpp/cp-02/up/Heartbeat");

    let mqtt_json: Value = serde_json::from_slice(&mqtt_payload).expect("parse mqtt payload");
    assert_eq!(mqtt_json["charge_point_id"], "cp-02");
    assert_eq!(mqtt_json["action"], "Heartbeat");
    assert_eq!(mqtt_json["timestamp"], "0");

    let resp_str = response.expect("response frame present");
    let resp_json: Value = serde_json::from_str(&resp_str).expect("parse response json");
    assert_eq!(
        resp_json,
        serde_json::json!([3, "msg-2", {"currentTime": "0"}])
    );

    let state = gw
        .charge_point_state("cp-02")
        .expect("charge point state exists");
    assert_eq!(state.last_heartbeat, 0);
}

#[test]
fn test_start_transaction_pre_epoch_clock_fallback() {
    let gw = OcppGateway::new(300);
    let pre_epoch = UNIX_EPOCH - Duration::from_secs(20);

    let boot_frame = r#"[2,"msg-init","BootNotification",{"chargePointVendor":"IndraCharge","chargePointModel":"HyperCharger-350kW"}]"#;
    gw.handle_inbound_message_at("cp-03", boot_frame, pre_epoch)
        .expect("boot register");

    let start_tx_frame = r#"[2,"msg-3","StartTransaction",{"connectorId":1,"idTag":"tag-123","meterStart":0,"timestamp":"0"}]"#;
    let (topic, mqtt_payload, response) = gw
        .handle_inbound_message_at("cp-03", start_tx_frame, pre_epoch)
        .expect("handle start transaction");

    assert_eq!(topic, "ocpp/cp-03/up/StartTransaction");

    let mqtt_json: Value = serde_json::from_slice(&mqtt_payload).expect("parse mqtt payload");
    assert_eq!(mqtt_json["charge_point_id"], "cp-03");
    assert_eq!(mqtt_json["action"], "StartTransaction");

    let resp_str = response.expect("response frame present");
    let resp_json: Value = serde_json::from_str(&resp_str).expect("parse response json");
    assert_eq!(
        resp_json,
        serde_json::json!([
            3,
            "msg-3",
            {
                "idTagInfo": {
                    "status": "Accepted"
                },
                "transactionId": 0
            }
        ])
    );

    let state = gw
        .charge_point_state("cp-03")
        .expect("charge point state exists");
    assert_eq!(state.status, "Charging");
    assert_eq!(state.current_transaction_id, Some(0));
}

#[test]
fn test_call_result_forwards_mqtt_message() {
    let gw = OcppGateway::new(300);
    let pre_epoch = UNIX_EPOCH - Duration::from_secs(10);
    let result_frame = r#"[3,"msg-4",{"status":"Accepted","customData":{"vendorId":"Indra"}}]"#;

    let (topic, mqtt_payload, response) = gw
        .handle_inbound_message_at("cp-04", result_frame, pre_epoch)
        .expect("handle call result");

    assert_eq!(topic, "ocpp/cp-04/up/result");
    assert!(response.is_none());

    let mqtt_json: Value = serde_json::from_slice(&mqtt_payload).expect("parse mqtt payload");
    assert_eq!(mqtt_json["charge_point_id"], "cp-04");
    assert_eq!(mqtt_json["message_id"], "msg-4");
    assert_eq!(mqtt_json["payload"]["status"], "Accepted");
    assert_eq!(mqtt_json["payload"]["customData"]["vendorId"], "Indra");
}

#[test]
fn test_call_error_forwards_mqtt_message() {
    let gw = OcppGateway::new(300);
    let pre_epoch = UNIX_EPOCH - Duration::from_secs(10);
    let error_frame = r#"[4,"msg-5","NotSupported","Requested action is not recognized",{}]"#;

    let (topic, mqtt_payload, response) = gw
        .handle_inbound_message_at("cp-05", error_frame, pre_epoch)
        .expect("handle call error");

    assert_eq!(topic, "ocpp/cp-05/up/error");
    assert!(response.is_none());

    let mqtt_json: Value = serde_json::from_slice(&mqtt_payload).expect("parse mqtt payload");
    assert_eq!(mqtt_json["charge_point_id"], "cp-05");
    assert_eq!(mqtt_json["message_id"], "msg-5");
    assert_eq!(mqtt_json["error_code"], "NotSupported");
    assert_eq!(
        mqtt_json["error_description"],
        "Requested action is not recognized"
    );
}

#[test]
fn test_call_frame_forwards_mqtt_message() {
    let gw = OcppGateway::new(300);
    let pre_epoch = UNIX_EPOCH - Duration::from_secs(10);
    let authorize_frame = r#"[2,"msg-auth","Authorize",{"idTag":"rfid-user-42"}]"#;

    let (topic, mqtt_payload, response) = gw
        .handle_inbound_message_at("cp-06", authorize_frame, pre_epoch)
        .expect("handle authorize call");

    assert_eq!(topic, "ocpp/cp-06/up/Authorize");
    assert!(response.is_some());

    let mqtt_json: Value = serde_json::from_slice(&mqtt_payload).expect("parse mqtt payload");
    assert_eq!(mqtt_json["charge_point_id"], "cp-06");
    assert_eq!(mqtt_json["action"], "Authorize");
    assert_eq!(mqtt_json["payload"]["idTag"], "rfid-user-42");
}
