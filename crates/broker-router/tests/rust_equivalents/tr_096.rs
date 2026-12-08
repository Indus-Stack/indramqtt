//! Subscription matching and unsubscribe pruning equivalents for `broker-router`.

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
fn tr_096_matches_exact_multi_level_among_siblings() {
    let router = Router::new();
    assert!(router.subscribe(
        &TopicFilter::new("this/topic").unwrap(),
        sub("subscriber1", 1)
    ));
    assert!(router.subscribe(
        &TopicFilter::new("this/topic2").unwrap(),
        sub("subscriber2", 2)
    ));
    assert!(router.subscribe(
        &TopicFilter::new("this/topic3").unwrap(),
        sub("subscriber3", 3)
    ));

    assert_eq!(
        matched_ids(&router, "this/topic"),
        vec!["subscriber1".to_string()]
    );
}

#[test]
fn tr_096_matches_exact_root_level_siblings() {
    let router = Router::new();
    assert!(router.subscribe(&TopicFilter::new("topic1").unwrap(), sub("subscriber1", 1)));
    assert!(router.subscribe(&TopicFilter::new("topic2").unwrap(), sub("subscriber2", 2)));
    assert!(router.subscribe(&TopicFilter::new("topic3").unwrap(), sub("subscriber3", 3)));

    assert_eq!(
        matched_ids(&router, "topic1"),
        vec!["subscriber1".to_string()]
    );
    assert_eq!(
        matched_ids(&router, "topic2"),
        vec!["subscriber2".to_string()]
    );
    assert_eq!(
        matched_ids(&router, "topic3"),
        vec!["subscriber3".to_string()]
    );
}

#[test]
fn tr_096_matches_single_level_wildcard_among_exact_siblings() {
    let router = Router::new();
    assert!(router.subscribe(&TopicFilter::new("this/+").unwrap(), sub("subscriber1", 1)));
    assert!(router.subscribe(
        &TopicFilter::new("this/topic2").unwrap(),
        sub("subscriber2", 2)
    ));
    assert!(router.subscribe(
        &TopicFilter::new("this/topic3").unwrap(),
        sub("subscriber3", 3)
    ));

    assert_eq!(
        matched_ids(&router, "this/topic1"),
        vec!["subscriber1".to_string()]
    );
}

#[test]
fn tr_096_matches_multiple_root_wildcard_subscribers() {
    let router = Router::new();
    let root_wc = TopicFilter::new("#").unwrap();
    assert!(router.subscribe(&root_wc, sub("subscriber", 1)));
    assert!(router.subscribe(&root_wc, sub("subscriber2", 2)));
    assert!(router.subscribe(&root_wc, sub("subscriber3", 3)));

    assert_eq!(
        matched_ids(&router, "topic"),
        vec![
            "subscriber".to_string(),
            "subscriber2".to_string(),
            "subscriber3".to_string(),
        ]
    );
}

#[test]
fn tr_096_resubscribe_same_client_across_all_qos_deduplicates() {
    let router = Router::new();
    let filter = TopicFilter::new("topic").unwrap();
    assert!(router.subscribe(&filter, Subscription::new("subscriber", 1, QoS::AtMostOnce)));
    assert!(router.subscribe(
        &filter,
        Subscription::new("subscriber", 2, QoS::AtLeastOnce)
    ));
    assert!(router.subscribe(
        &filter,
        Subscription::new("subscriber", 3, QoS::ExactlyOnce)
    ));

    assert_eq!(router.subscription_count(), 1);
    let matches = router.matches(&Topic::new("topic").unwrap());
    assert_eq!(matches.len(), 1);
    let only = matches.iter().next().expect("one subscription");
    assert_eq!(only.client_id.as_ref(), "subscriber");
    assert_eq!(only.qos, QoS::ExactlyOnce);
}

#[test]
fn tr_096_unsubscribe_from_empty_router_is_noop() {
    let router = Router::new();
    router.unsubscribe(&TopicFilter::new("topic").unwrap(), "subscriber");

    assert_eq!(router.subscription_count(), 0);
    assert!(router.matches(&Topic::new("topic").unwrap()).is_empty());
}

#[test]
fn tr_096_unsubscribe_shared_parent_siblings_gradually() {
    let router = Router::new();
    let f1 = TopicFilter::new("topic/topic1").unwrap();
    let f2 = TopicFilter::new("topic/topic2").unwrap();
    let f3 = TopicFilter::new("topic/topic3").unwrap();

    assert!(router.subscribe(&f1, sub("subscriber1", 1)));
    assert!(router.subscribe(&f1, sub("subscriber2", 2)));
    assert!(router.subscribe(&f2, sub("subscriber3", 3)));
    assert!(router.subscribe(&f3, sub("subscriber4", 4)));
    assert_eq!(router.subscription_count(), 4);

    router.unsubscribe(&f1, "subscriber1");
    assert_eq!(router.subscription_count(), 3);
    assert_eq!(
        matched_ids(&router, "topic/topic1"),
        vec!["subscriber2".to_string()]
    );

    router.unsubscribe(&f1, "subscriber2");
    assert_eq!(router.subscription_count(), 2);
    assert!(matched_ids(&router, "topic/topic1").is_empty());

    router.unsubscribe(&f2, "subscriber3");
    assert_eq!(router.subscription_count(), 1);
    assert!(matched_ids(&router, "topic/topic2").is_empty());
    assert_eq!(
        matched_ids(&router, "topic/topic3"),
        vec!["subscriber4".to_string()]
    );

    router.unsubscribe(&f3, "subscriber4");
    assert_eq!(router.subscription_count(), 0);
    assert!(matched_ids(&router, "topic/topic3").is_empty());
}

#[test]
fn tr_096_unsubscribe_three_level_siblings_gradually() {
    let router = Router::new();
    let f1 = TopicFilter::new("topic/topic1/part1").unwrap();
    let f2 = TopicFilter::new("topic/topic1/part2").unwrap();
    let f3 = TopicFilter::new("topic/topic1/part3").unwrap();

    assert!(router.subscribe(&f1, sub("subscriber1", 1)));
    assert!(router.subscribe(&f1, sub("subscriber2", 2)));
    assert!(router.subscribe(&f2, sub("subscriber3", 3)));
    assert!(router.subscribe(&f3, sub("subscriber4", 4)));
    assert_eq!(router.subscription_count(), 4);

    router.unsubscribe(&f1, "subscriber1");
    assert_eq!(router.subscription_count(), 3);
    assert_eq!(
        matched_ids(&router, "topic/topic1/part1"),
        vec!["subscriber2".to_string()]
    );

    router.unsubscribe(&f1, "subscriber2");
    assert_eq!(router.subscription_count(), 2);
    assert!(matched_ids(&router, "topic/topic1/part1").is_empty());

    router.unsubscribe(&f2, "subscriber3");
    assert_eq!(router.subscription_count(), 1);
    assert!(matched_ids(&router, "topic/topic1/part2").is_empty());
    assert_eq!(
        matched_ids(&router, "topic/topic1/part3"),
        vec!["subscriber4".to_string()]
    );

    router.unsubscribe(&f3, "subscriber4");
    assert_eq!(router.subscription_count(), 0);
    assert!(matched_ids(&router, "topic/topic1/part3").is_empty());
}

#[test]
fn tr_096_unsubscribe_same_client_across_sibling_topics() {
    let router = Router::new();
    let f1 = TopicFilter::new("topic/topic1").unwrap();
    let f2 = TopicFilter::new("topic/topic2").unwrap();
    let f3 = TopicFilter::new("topic/topic3").unwrap();

    assert!(router.subscribe(&f1, sub("subscriber", 1)));
    assert!(router.subscribe(&f2, sub("subscriber", 2)));
    assert!(router.subscribe(&f3, sub("subscriber", 3)));
    assert_eq!(router.subscription_count(), 3);

    router.unsubscribe(&f1, "subscriber");
    router.unsubscribe(&f2, "subscriber");
    router.unsubscribe(&f3, "subscriber");

    assert_eq!(router.subscription_count(), 0);
    assert!(matched_ids(&router, "topic/topic1").is_empty());
    assert!(matched_ids(&router, "topic/topic2").is_empty());
    assert!(matched_ids(&router, "topic/topic3").is_empty());
}

#[test]
fn tr_096_unsubscribe_multi_level_subscription_clears_matches() {
    let router = Router::new();
    let filter = TopicFilter::new("my/topic/subscription").unwrap();

    assert!(router.subscribe(&filter, sub("subscriber", 1)));
    assert_eq!(router.subscription_count(), 1);
    assert_eq!(
        matched_ids(&router, "my/topic/subscription"),
        vec!["subscriber".to_string()]
    );

    router.unsubscribe(&filter, "subscriber");
    assert_eq!(router.subscription_count(), 0);
    assert!(matched_ids(&router, "my/topic/subscription").is_empty());
}
