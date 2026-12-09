//! Route table add, delete, incremental pruning, and presence equivalents for `broker-router`.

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

fn has_routes(router: &Router, topic: &str) -> bool {
    let topic = Topic::new(topic).expect("valid concrete topic");
    !router.matches(&topic).is_empty()
}

#[test]
fn tr_098_router_add_delete() {
    let router = Router::new();
    let f_exact = TopicFilter::new("a/b/c").expect("valid filter");
    let f_wild = TopicFilter::new("a/+/b").expect("valid filter");

    assert!(router.subscribe(&f_exact, sub("c1", 1)));
    assert!(router.subscribe(&f_exact, sub("c1", 1)));
    assert_eq!(router.subscription_count(), 1);

    assert!(router.subscribe(&f_wild, sub("c2", 2)));
    assert_eq!(router.subscription_count(), 2);
    assert_eq!(matched_ids(&router, "a/b/c"), vec!["c1".to_string()]);
    assert_eq!(matched_ids(&router, "a/c/b"), vec!["c2".to_string()]);

    router.unsubscribe(&f_exact, "c1");
    assert_eq!(router.subscription_count(), 1);
    assert!(matched_ids(&router, "a/b/c").is_empty());
    assert_eq!(matched_ids(&router, "a/c/b"), vec!["c2".to_string()]);

    router.unsubscribe(&f_wild, "c2");
    assert_eq!(router.subscription_count(), 0);
    assert!(matched_ids(&router, "a/c/b").is_empty());
}

#[test]
fn tr_098_router_add_delete_incremental() {
    let router = Router::new();
    let f_exact = TopicFilter::new("a/b/c").expect("valid filter");
    let f_plus_c = TopicFilter::new("a/+/c").expect("valid filter");
    let f_plus_plus = TopicFilter::new("a/+/+").expect("valid filter");
    let f_ab_hash = TopicFilter::new("a/b/#").expect("valid filter");
    let f_root_hash = TopicFilter::new("#").expect("valid filter");

    assert!(router.subscribe(&f_exact, sub("c_exact", 1)));
    assert!(router.subscribe(&f_plus_c, sub("c_plus_c", 2)));
    assert!(router.subscribe(&f_plus_plus, sub("c_plus_plus", 3)));
    assert!(router.subscribe(&f_ab_hash, sub("c_ab_hash", 4)));
    assert!(router.subscribe(&f_root_hash, sub("c_root_hash", 5)));

    assert_eq!(
        matched_ids(&router, "a/b/c"),
        vec![
            "c_ab_hash".to_string(),
            "c_exact".to_string(),
            "c_plus_c".to_string(),
            "c_plus_plus".to_string(),
            "c_root_hash".to_string(),
        ]
    );

    router.unsubscribe(&f_plus_c, "c_plus_c");
    assert_eq!(
        matched_ids(&router, "a/b/c"),
        vec![
            "c_ab_hash".to_string(),
            "c_exact".to_string(),
            "c_plus_plus".to_string(),
            "c_root_hash".to_string(),
        ]
    );

    router.unsubscribe(&f_plus_plus, "c_plus_plus");
    assert_eq!(
        matched_ids(&router, "a/b/c"),
        vec![
            "c_ab_hash".to_string(),
            "c_exact".to_string(),
            "c_root_hash".to_string(),
        ]
    );

    router.unsubscribe(&f_ab_hash, "c_ab_hash");
    assert_eq!(
        matched_ids(&router, "a/b/c"),
        vec!["c_exact".to_string(), "c_root_hash".to_string()]
    );

    router.unsubscribe(&f_exact, "c_exact");
    assert_eq!(
        matched_ids(&router, "a/b/c"),
        vec!["c_root_hash".to_string()]
    );
}

#[test]
fn tr_098_router_has_routes() {
    let router = Router::new();
    let topic = "devices/d1/messages";
    let f_exact = TopicFilter::new(topic).expect("valid filter");
    let f_wild = TopicFilter::new("devices/+/messages").expect("valid filter");

    assert!(!has_routes(&router, topic));

    assert!(router.subscribe(&f_exact, sub("c1", 1)));
    assert!(has_routes(&router, topic));

    router.unsubscribe(&f_exact, "c1");
    assert!(!has_routes(&router, topic));

    assert!(router.subscribe(&f_wild, sub("c2", 2)));
    assert!(has_routes(&router, topic));
    assert!(!has_routes(&router, "devices/d1/status"));

    router.unsubscribe(&f_wild, "c2");
    assert!(!has_routes(&router, topic));
}

#[test]
fn tr_098_router_match_routes() {
    let router = Router::new();
    let f_exact = TopicFilter::new("a/b/c").expect("valid filter");
    let f_plus_c = TopicFilter::new("a/+/c").expect("valid filter");
    let f_ab_hash = TopicFilter::new("a/b/#").expect("valid filter");
    let f_root_hash = TopicFilter::new("#").expect("valid filter");

    assert!(router.subscribe(&f_exact, sub("c_exact", 1)));
    assert!(router.subscribe(&f_plus_c, sub("c_plus_c", 2)));
    assert!(router.subscribe(&f_ab_hash, sub("c_ab_hash", 3)));
    assert!(router.subscribe(&f_root_hash, sub("c_root_hash", 4)));

    assert_eq!(
        matched_ids(&router, "a/b/c"),
        vec![
            "c_ab_hash".to_string(),
            "c_exact".to_string(),
            "c_plus_c".to_string(),
            "c_root_hash".to_string(),
        ]
    );

    router.unsubscribe(&f_exact, "c_exact");
    router.unsubscribe(&f_plus_c, "c_plus_c");
    router.unsubscribe(&f_ab_hash, "c_ab_hash");
    router.unsubscribe(&f_root_hash, "c_root_hash");

    assert!(matched_ids(&router, "a/b/c").is_empty());
    assert_eq!(router.subscription_count(), 0);
}
