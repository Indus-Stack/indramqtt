//! Conformance tests for core MQTT keepalive and stream handling (part 14).
//!
//! Proves that the kernel listener resets keepalive deadlines on PINGREQ packets,
//! avoids premature deadline firing, and reassembles fragmented TCP byte chunks.

use std::time::Duration;

use super::support::*;

/// Keepalive duration in seconds for keepalive deadline test cases.
/// The protocol specifies idle timeout at 1.5 times this interval (3000 ms).
const KA_SECS: u16 = 2;

/// Pause before sending the first PINGREQ packet during deadline reset verification.
/// At 1500 ms, the connection is halfway to the 3000 ms deadline.
const PRE_RESET_DELAY: Duration = Duration::from_millis(1500);

/// Pause after sending the first PINGREQ packet during deadline reset verification.
/// At 1800 ms after the reset, total elapsed time from connection is 3300 ms.
/// This exceeds the initial 3000 ms deadline, proving that the timer reset.
const POST_RESET_DELAY: Duration = Duration::from_millis(1800);

/// Pause equal to the keepalive interval (2000 ms).
/// Verifies that the deadline does not fire prematurely at 1.0 times keepalive.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_millis(2000);

/// Idle duration that exceeds the 3000 ms keepalive deadline (1.5 times keepalive).
/// Causes the kernel listener to close the idle connection.
const IDLE_EXCEED_DEADLINE: Duration = Duration::from_millis(3500);

/// Timeout bound for observing socket closure on an expired connection.
const CLOSE_TIMEOUT: Duration = Duration::from_millis(2000);

/// Inter-chunk delay for fragmented packet delivery over a TCP stream.
const CHUNK_DELAY: Duration = Duration::from_millis(50);

/// An incoming PINGREQ packet resets the keepalive timer and keeps the connection open.
/// When the broker does not reset the keepalive timer upon receiving a PINGREQ packet,
/// `assert_eq!(head, 0xD0, "PINGREQ sent before keepalive deadline resets timer and receives PINGRESP past original deadline")` is the assertion that fails.
#[tokio::test]
async fn ta_014_keepalive_ping_resets_timer() {
    let kernel = spawn_kernel("ta-014-ka-reset", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "ta14-ka-reset-cli", true, KA_SECS).await);

    // Sleep 1500 ms, which is within the 3000 ms keepalive deadline.
    tokio::time::sleep(PRE_RESET_DELAY).await;

    // Send PINGREQ to reset the keepalive deadline.
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(head, 0xD0, "PINGREQ receives PINGRESP");
    assert!(body.is_empty(), "PINGRESP body is empty");

    // Sleep 1800 ms. Total time from connect is 3300 ms, exceeding original 3000 ms deadline.
    tokio::time::sleep(POST_RESET_DELAY).await;

    // Send second PINGREQ. Connection must still be open because the deadline was reset.
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "PINGREQ sent before keepalive deadline resets timer and receives PINGRESP past original deadline"
    );
    assert!(body.is_empty(), "PINGRESP body is empty");

    // Stay idle past the new deadline (3500 ms > 3000 ms).
    tokio::time::sleep(IDLE_EXCEED_DEADLINE).await;

    // The idle connection closes after the keepalive deadline expires.
    let closed = tokio::time::timeout(CLOSE_TIMEOUT, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "idle connection closes after keepalive deadline expires"
    );

    kernel.finish().await;
}

/// A keepalive deadline does not fire early at the keepalive interval.
/// When the broker closes the connection before 1.5 times the keepalive interval,
/// `assert_eq!(head, 0xD0, "connection stays open throughout keepalive interval and answers PINGREQ before deadline")` is the assertion that fails.
#[tokio::test]
async fn ta_014_keepalive_deadline_not_early() {
    let kernel = spawn_kernel("ta-014-ka-early", None).await;
    let mut sock = dial(kernel.mqtt_port).await;
    assert!(!connect_client(&mut sock, "ta14-ka-early-cli", true, KA_SECS).await);

    // Sleep for the exact keepalive interval (2000 ms).
    // The protocol specifies deadline at 1.5 times keepalive (3000 ms).
    tokio::time::sleep(KEEP_ALIVE_INTERVAL).await;

    // Send PINGREQ. Connection must remain open.
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "connection stays open throughout keepalive interval and answers PINGREQ before deadline"
    );
    assert!(body.is_empty(), "PINGRESP body is empty");

    // Stay idle past the new deadline (3500 ms > 3000 ms).
    tokio::time::sleep(IDLE_EXCEED_DEADLINE).await;

    // The connection closes after the full 1.5 times keepalive deadline expires.
    let closed = tokio::time::timeout(CLOSE_TIMEOUT, read_mqtt_packet(&mut sock)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "idle connection closes after 1.5x keepalive deadline expires"
    );

    kernel.finish().await;
}

/// An incoming MQTT TCP connection parses packets received in separate byte chunks.
/// When the broker fails to reassemble split frames across socket reads,
/// `assert_eq!(head, 0xD0, "PINGREQ split across chunk reads receives PINGRESP")` is the assertion that fails.
#[tokio::test]
async fn ta_014_tcp_chunk_parsing_conn() {
    let kernel = spawn_kernel("ta-014-tcp-chunk", None).await;
    let mut sock = dial(kernel.mqtt_port).await;

    // Send CONNECT packet in three chunks across separate writes.
    let connect = connect311("ta14-chunk-cli", true, 60);
    assert!(connect.len() > 6, "CONNECT packet has sufficient length");
    send(&mut sock, &connect[..2]).await;
    tokio::time::sleep(CHUNK_DELAY).await;
    send(&mut sock, &connect[2..6]).await;
    tokio::time::sleep(CHUNK_DELAY).await;
    send(&mut sock, &connect[6..]).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(head & 0xF0, 0x20, "CONNECT sent in chunks receives CONNACK");
    let (_, code) = parse_connack311(&body);
    assert_eq!(code, 0, "CONNACK return code is 0");

    // Send PINGREQ split into two separate 1-byte chunks.
    send(&mut sock, &[0xC0]).await;
    tokio::time::sleep(CHUNK_DELAY).await;
    send(&mut sock, &[0x00]).await;

    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "PINGREQ split across chunk reads receives PINGRESP"
    );
    assert!(body.is_empty(), "PINGRESP body is empty");

    // Send PUBLISH packet split across two halves.
    let pub_pkt = publish311("ta14/chunk/test", 0, 0, false, b"chunked-payload");
    let mid = pub_pkt.len() / 2;
    send(&mut sock, &pub_pkt[..mid]).await;
    tokio::time::sleep(CHUNK_DELAY).await;
    send(&mut sock, &pub_pkt[mid..]).await;

    // Verify stream and parser remain valid with a complete PINGREQ.
    send(&mut sock, &[0xC0, 0x00]).await;
    let (head, body) = recv(&mut sock).await;
    assert_eq!(
        head, 0xD0,
        "PINGREQ after chunked publish receives PINGRESP"
    );
    assert!(body.is_empty(), "PINGRESP body is empty");

    kernel.finish().await;
}
