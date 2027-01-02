//! Session-level regression tests for per-queued-message shared-group
//! tracking (Behaviour 4, DF-37).
//!
//! These tests prove that `QueuedMessage.shared_group` is stored per
//! message (not per topic) and that `take_shared_unacked` filters the
//! offline queue by `msg.shared_group` in FIFO order, retaining ordinary
//! messages and messages whose group has no other member.

use broker_protocol::{QoS, Topic};
use broker_session::{QueuedMessage, Session, SessionId};
use bytes::Bytes;
use std::sync::Arc;

fn qm(topic: &str, qos: QoS, group: Option<&str>) -> QueuedMessage {
    QueuedMessage {
        topic: Topic::new(topic).expect("topic parses"),
        qos,
        retain: false,
        payload: Bytes::from_static(b"payload"),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: broker_session::StoredV5Props::default(),
        shared_group: group.map(Arc::from),
        from_rule: false,
    }
}

#[tokio::test]
async fn take_shared_unacked_extracts_only_groups_with_other_member() {
    // Ordinary + g1 + g2 messages on the same topic. g1 has another
    // member, g2 does not. Ordinary messages are never redispatched to a
    // shared group.
    let session = Session::new(SessionId(1), "sess-a".to_string(), false);
    session.push_offline(qm("t", QoS::AtLeastOnce, None));
    session.push_offline(qm("t", QoS::AtLeastOnce, Some("g1")));
    session.push_offline(qm("t", QoS::AtLeastOnce, Some("g2")));
    assert_eq!(session.offline_len(), 3);

    let extracted = session.take_shared_unacked(|group| group == "g1");

    // Only the g1 message is extracted, in FIFO position order.
    assert_eq!(extracted.len(), 1);
    assert_eq!(extracted[0].0, Arc::from("g1"));
    assert_eq!(extracted[0].1, Topic::new("t").expect("topic parses"));
    assert_eq!(extracted[0].2, QoS::AtLeastOnce);

    // Ordinary and g2 messages remain in the queue, FIFO order preserved.
    let remaining = session.drain_offline();
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining[0].shared_group, None);
    assert_eq!(remaining[1].shared_group, Some(Arc::from("g2")));
}

#[tokio::test]
async fn take_shared_unacked_retains_group_without_other_member() {
    // g2 has no other member: its message stays in the queue with
    // shared_group preserved.
    let session = Session::new(SessionId(2), "sess-b".to_string(), false);
    session.push_offline(qm("t", QoS::AtLeastOnce, Some("g2")));
    session.push_offline(qm("t", QoS::AtLeastOnce, Some("g1")));

    let extracted = session.take_shared_unacked(|group| group == "g1");

    // g1 extracted, g2 retained.
    assert_eq!(extracted.len(), 1);
    assert_eq!(extracted[0].0, Arc::from("g1"));

    let remaining = session.drain_offline();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].shared_group, Some(Arc::from("g2")));
}

#[tokio::test]
async fn take_shared_unacked_never_extracts_ordinary_messages() {
    // Ordinary messages (shared_group: None) are never redispatched to a
    // shared group, even when has_other_member returns true for any
    // group.
    let session = Session::new(SessionId(3), "sess-c".to_string(), false);
    session.push_offline(qm("t", QoS::AtLeastOnce, None));
    session.push_offline(qm("t", QoS::AtLeastOnce, None));

    let extracted = session.take_shared_unacked(|group| group == "g1");
    assert!(extracted.is_empty(), "ordinary messages must stay in queue");

    let remaining = session.drain_offline();
    assert_eq!(remaining.len(), 2);
    assert!(remaining.iter().all(|m| m.shared_group.is_none()));
}

#[tokio::test]
async fn take_offline_retained_preserves_shared_group() {
    // take_offline_retained drains all messages without stripping
    // shared_group.
    let session = Session::new(SessionId(4), "sess-d".to_string(), false);
    session.push_offline(qm("t", QoS::AtLeastOnce, Some("g1")));
    session.push_offline(qm("t", QoS::AtMostOnce, None));
    session.push_offline(qm("t", QoS::AtLeastOnce, Some("g2")));

    let drained = session.take_offline_retained();
    assert_eq!(drained.len(), 3);
    assert_eq!(drained[0].shared_group, Some(Arc::from("g1")));
    assert_eq!(drained[1].shared_group, None);
    assert_eq!(drained[2].shared_group, Some(Arc::from("g2")));
}

#[tokio::test]
async fn confirm_offline_consumed_preserves_shared_group() {
    // Unrouted messages passed back to confirm_offline_consumed keep
    // their shared_group in memory.
    let session = Session::new(SessionId(5), "sess-e".to_string(), false);
    session.push_offline(qm("t", QoS::AtLeastOnce, None));
    session.push_offline(qm("t", QoS::AtLeastOnce, Some("g1")));

    let drained = session.take_offline_retained();
    assert_eq!(drained.len(), 2);

    // Return only the g1 message as unrouted.
    session.confirm_offline_consumed(vec![drained[1].clone()]);

    let remaining = session.drain_offline();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].shared_group, Some(Arc::from("g1")));
}
