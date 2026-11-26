//! Conformance tests for basic MQTT behaviours (part 37).
//!
//! Proves that the broker terminates connections when keepalive expires,
//! delivers shared subscription messages to exactly one subscriber, and
//! suppresses own publish delivery for subscriptions with no-local set
//! over real TCP sockets.

use super::support::*;
use std::time::Duration;

/// Bound for idle keepalive closure. A keepalive of 2 seconds expires at 3 seconds.
const KEEPALIVE_EXPIRY_BOUND: Duration = Duration::from_secs(10);

/// Proves that when a client keepalive timer expires without incoming packets or ping requests,
/// the broker closes the connection.
/// When the broker fails to close the expired connection,
/// `assert!(matches!(closed, Ok(Err(_))))` is the assertion that fails.
#[tokio::test]
async fn ta_037_publish_while_keepalive_expires() {
    let kernel = spawn_kernel("ta-037-keepalive", None).await;
    let mut idle = dial(kernel.mqtt_port).await;
    send(&mut idle, &connect311("ta37-keep-idle", true, 2)).await;
    let (head, body) = recv(&mut idle).await;
    assert_eq!(head, 0x20);
    assert_eq!(body[1], 0x00);

    // Keepalive is 2 seconds. Broker closes the socket after 1.5 times keepalive (3 seconds).
    let closed = tokio::time::timeout(KEEPALIVE_EXPIRY_BOUND, read_mqtt_packet(&mut idle)).await;
    assert!(
        matches!(closed, Ok(Err(_))),
        "idle connection must be closed by broker upon keepalive expiration"
    );

    kernel.finish().await;
}

/// Proves that when a client subscribes to a shared subscription topic filter,
/// the broker delivers matching published messages to exactly one group subscriber.
/// When the broker fails to distribute to one subscriber,
/// `assert!(other_res.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_037_shared_subscription() {
    let kernel = spawn_kernel("ta-037-shared", None).await;
    let topic = "ta37/shared/dispatch";
    let share = "$share/ta37group/ta37/shared/dispatch";

    let mut sub1 = dial(kernel.mqtt_port).await;
    send(&mut sub1, &connect311("ta37-sh-sub1", true, 60)).await;
    let (head1, _) = recv(&mut sub1).await;
    assert_eq!(head1, 0x20);
    send(&mut sub1, &subscribe(1, &[(share, 1)])).await;
    let (shead1, _) = recv(&mut sub1).await;
    assert_eq!(shead1, 0x90);

    let mut sub2 = dial(kernel.mqtt_port).await;
    send(&mut sub2, &connect311("ta37-sh-sub2", true, 60)).await;
    let (head2, _) = recv(&mut sub2).await;
    assert_eq!(head2, 0x20);
    send(&mut sub2, &subscribe(2, &[(share, 1)])).await;
    let (shead2, _) = recv(&mut sub2).await;
    assert_eq!(shead2, 0x90);

    let mut pub_sock = dial(kernel.mqtt_port).await;
    send(&mut pub_sock, &connect311("ta37-sh-pub", true, 60)).await;
    let (phead, _) = recv(&mut pub_sock).await;
    assert_eq!(phead, 0x20);

    // Publish to the shared topic filter.
    send(
        &mut pub_sock,
        &publish311(topic, 1, 1, false, b"ta37-shared-payload"),
    )
    .await;
    let (ack_head, _) = recv(&mut pub_sock).await;
    assert_eq!(ack_head, 0x40);

    // Exactly one subscriber in the shared group receives the message.
    let (winner_head, winner_body, winner_idx) = tokio::select! {
        (head, body) = recv(&mut sub1) => (head, body, 1),
        (head, body) = recv(&mut sub2) => (head, body, 2),
    };
    assert_eq!(winner_head & 0xF0, 0x30, "delivered packet must be PUBLISH");
    assert_eq!(
        &winner_body[winner_body.len() - b"ta37-shared-payload".len()..],
        b"ta37-shared-payload",
        "delivered payload must match published bytes"
    );

    // The other group member must receive no message.
    let other_res = if winner_idx == 1 {
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub2)).await
    } else {
        tokio::time::timeout(QUIET, read_mqtt_packet(&mut sub1)).await
    };
    assert!(
        other_res.is_err(),
        "second subscriber in shared group must not receive message"
    );

    kernel.finish().await;
}

/// Proves that when an MQTT 5 client subscribes with the no-local option set,
/// the broker does not send publishes back to that client.
/// When the broker violates no-local isolation and delivers to the publishing client,
/// `assert!(quiet.is_err())` is the assertion that fails.
#[tokio::test]
async fn ta_037_no_local() {
    let kernel = spawn_kernel("ta-037-nolocal", None).await;
    let topic = "ta37/nl/filter";

    let mut client1 = dial(kernel.mqtt_port).await;
    send(&mut client1, &connect5("ta37-nl-sub1", true, 60, 0)).await;
    let (head1, _) = recv(&mut client1).await;
    assert_eq!(head1 & 0xF0, 0x20);

    let mut client2 = dial(kernel.mqtt_port).await;
    send(&mut client2, &connect5("ta37-nl-sub2", true, 60, 0)).await;
    let (head2, _) = recv(&mut client2).await;
    assert_eq!(head2 & 0xF0, 0x20);

    // Client 1 subscribes with No-Local enabled (bit 2 = 0x04).
    send(&mut client1, &subscribe_v5(1, &[(topic, 0x04)], 0)).await;
    let (shead1, _) = recv(&mut client1).await;
    assert_eq!(shead1, 0x90);

    // Client 2 subscribes normally with No-Local disabled (0x00).
    send(&mut client2, &subscribe_v5(1, &[(topic, 0x00)], 0)).await;
    let (shead2, _) = recv(&mut client2).await;
    assert_eq!(shead2, 0x90);

    // Client 1 publishes to the topic.
    send(
        &mut client1,
        &publish5(topic, 0, 0, false, None, b"ta37-nl-payload"),
    )
    .await;

    // Client 2 receives the publish delivery.
    let (dhead, dbody) = recv(&mut client2).await;
    assert_eq!(dhead & 0xF0, 0x30);
    let p = parse_publish5(dhead, &dbody);
    assert_eq!(
        p.payload, b"ta37-nl-payload",
        "other subscriber receives publish"
    );

    // Client 1 with No-Local enabled must not receive its own publish.
    let quiet = tokio::time::timeout(QUIET, read_mqtt_packet(&mut client1)).await;
    assert!(
        quiet.is_err(),
        "no-local subscription must not receive own publish"
    );

    kernel.finish().await;
}
