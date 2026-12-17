use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use broker_delayed::{DelayedEntry, DelayedScheduler};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[test]
fn tc_020_basic_usage_info_tracks_pending_count() {
    let scheduler = Arc::new(DelayedScheduler::new());
    scheduler.set_max_messages(10_000);
    assert!(scheduler.is_empty());
    assert_eq!(scheduler.len(), 0);
    assert_eq!(scheduler.scheduled_count(), 0);

    let now = now_ms();
    for delay_secs in 1u64..=4 {
        let entry = DelayedEntry {
            id: scheduler.next_id(),
            deliver_at_ms: now + delay_secs * 1_000,
            publish_at_ms: now,
            topic: "delayed".to_string(),
            qos: 0,
            retain: false,
            payload: b"payload".to_vec(),
            publisher: None,
            username: None,
            publisher_tenant: "default".to_string(),
            v5_format: 0,
            v5_expiry: None,
            v5_users: Vec::new(),
        };
        assert_eq!(scheduler.persist_and_schedule(entry, delay_secs), Ok(()));
    }

    assert!(!scheduler.is_empty());
    assert_eq!(scheduler.len(), 4);
    assert_eq!(scheduler.scheduled_count(), 4);
}
