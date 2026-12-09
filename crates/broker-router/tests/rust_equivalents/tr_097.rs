//! Trie pruning, sibling isolation, and resubscribe edge-case equivalents for `broker-router`.

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_router::{Router, Subscription};

fn sub(client_id: &str, conn_id: u64) -> Subscription {
    Subscription::new(client_id, conn_id, QoS::AtMostOnce)
}

fn matched_ids(router: &Router, topic: &str) -> Vec<String> {
    let topic = Topic::new(topic).expect("valid concrete topic");
    let mut ids: Vec<String> = router
        .matches(&topic)
        .into_iter()
        .map(|s| s.client_id.to_string())
        .collect();
    ids.sort();
    ids
}

#[test]
fn tr_097_unsubscribe_sibling_preserves_other_branch() {
    let router = Router::new();
    let f1 = TopicFilter::new("my/topic").unwrap();
    let f2 = TopicFilter::new("my/second").unwrap();

    assert!(router.subscribe(&f1, sub("subscriber", 1)));
    assert!(router.subscribe(&f2, sub("subscriber2", 2)));
    assert_eq!(router.subscription_count(), 2);

    router.unsubscribe(&f1, "subscriber");
    assert_eq!(router.subscription_count(), 1);
    assert!(matched_ids(&router, "my/topic").is_empty());
    assert_eq!(
        matched_ids(&router, "my/second"),
        vec!["subscriber2".to_string()]
    );
}

#[test]
fn tr_097_unsubscribe_wildcard_sibling_preserves_other_branch() {
    let router = Router::new();
    let f1 = TopicFilter::new("my/topic/#").unwrap();
    let f2 = TopicFilter::new("my/second/#").unwrap();

    assert!(router.subscribe(&f1, sub("subscriber", 1)));
    assert!(router.subscribe(&f2, sub("subscriber2", 2)));
    assert_eq!(router.subscription_count(), 2);

    router.unsubscribe(&f1, "subscriber");
    assert_eq!(router.subscription_count(), 1);
    assert!(matched_ids(&router, "my/topic/a").is_empty());
    assert_eq!(
        matched_ids(&router, "my/second/a"),
        vec!["subscriber2".to_string()]
    );
}

#[test]
fn tr_097_resubscribe_after_unsubscribe_restores_match() {
    let router = Router::new();
    let filter = TopicFilter::new("topic/t").unwrap();

    assert!(router.subscribe(&filter, sub("subscriber", 1)));
    router.unsubscribe(&filter, "subscriber");
    assert_eq!(router.subscription_count(), 0);
    assert!(matched_ids(&router, "topic/t").is_empty());

    assert!(router.subscribe(&filter, sub("subscriber", 2)));
    assert_eq!(router.subscription_count(), 1);
    assert_eq!(
        matched_ids(&router, "topic/t"),
        vec!["subscriber".to_string()]
    );
}

#[test]
fn tr_097_unsubscribe_and_add_siblings_under_same_parent() {
    let router = Router::new();
    let f_ab = TopicFilter::new("a/b").unwrap();
    let f_ac = TopicFilter::new("a/c").unwrap();
    let f_ad = TopicFilter::new("a/d").unwrap();
    let f_ae = TopicFilter::new("a/e").unwrap();

    assert!(router.subscribe(&f_ab, sub("subscriber", 1)));
    assert!(router.subscribe(&f_ac, sub("subscriber", 1)));
    router.unsubscribe(&f_ac, "subscriber");
    assert!(router.subscribe(&f_ad, sub("subscriber", 1)));
    assert!(router.subscribe(&f_ae, sub("subscriber", 1)));

    assert!(matched_ids(&router, "a/c").is_empty());
    assert_eq!(router.subscription_count(), 3);
    assert_eq!(matched_ids(&router, "a/b"), vec!["subscriber".to_string()]);
    assert_eq!(matched_ids(&router, "a/d"), vec!["subscriber".to_string()]);
    assert_eq!(matched_ids(&router, "a/e"), vec!["subscriber".to_string()]);
}

#[test]
fn tr_097_resubscribe_different_qos_with_many_subscribers() {
    let router = Router::new();
    let filter = TopicFilter::new("a/b").unwrap();

    assert!(router.subscribe(&filter, Subscription::new("client1", 1, QoS::ExactlyOnce)));
    for i in 0..32u64 {
        let client = format!("client{}", i + 2);
        assert!(router.subscribe(&filter, Subscription::new(client, i + 2, QoS::ExactlyOnce)));
    }
    assert!(router.subscribe(&filter, Subscription::new("client1", 100, QoS::AtLeastOnce)));

    let matches = router.matches(&Topic::new("a/b").unwrap());
    assert_eq!(matches.len(), 33);
    assert_eq!(router.subscription_count(), 33);

    let client1 = matches
        .iter()
        .find(|s| s.client_id.as_ref() == "client1")
        .expect("client1 present in matches");
    assert_eq!(client1.qos, QoS::AtLeastOnce);
}

#[test]
fn tr_097_unsubscribe_shorter_wildcard_preserves_deeper_filters() {
    let router = Router::new();
    let f_short = TopicFilter::new("/+").unwrap();
    let f_bc = TopicFilter::new("/+/b/c").unwrap();
    let f_cd = TopicFilter::new("/+/c/d").unwrap();

    assert!(router.subscribe(&f_short, sub("subscriber", 1)));
    assert!(router.subscribe(&f_bc, sub("subscriber", 1)));
    assert!(router.subscribe(&f_cd, sub("subscriber", 1)));

    router.unsubscribe(&f_short, "subscriber");
    assert!(matched_ids(&router, "/a").is_empty());
    assert_eq!(router.subscription_count(), 2);
    assert_eq!(
        matched_ids(&router, "/a/b/c"),
        vec!["subscriber".to_string()]
    );
    assert_eq!(
        matched_ids(&router, "/a/c/d"),
        vec!["subscriber".to_string()]
    );
}
