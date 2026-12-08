//! Topic index edge-case, property, and subscription option equivalents for `broker-router`.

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

struct XorShift64(u64);

impl XorShift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() % (upper as u64)) as usize
    }
}

fn random_topic(rng: &mut XorShift64) -> Vec<String> {
    const FIXED: [&str; 4] = ["foo", "bar", "baz", "xyzzy"];
    let depth = 1 + rng.gen_range(5);
    (0..depth)
        .map(|_| {
            if rng.gen_range(2) == 0 {
                FIXED[rng.gen_range(FIXED.len())].to_string()
            } else {
                format!("{:02x}", rng.gen_range(16))
            }
        })
        .collect()
}

fn random_filter(rng: &mut XorShift64, topic_levels: &[String]) -> String {
    let mut levels = Vec::new();
    for level in topic_levels {
        match rng.gen_range(8) {
            0 => {
                levels.push("#".to_string());
                break;
            }
            1 | 2 => levels.push("+".to_string()),
            _ => levels.push(level.clone()),
        }
    }
    if levels.is_empty() {
        levels.push("#".to_string());
    }
    levels.join("/")
}

#[test]
fn tr_095_prop_edgecase() {
    assert!(TopicFilter::new("").is_err());

    let router = Router::new();
    assert!(router.subscribe(
        &TopicFilter::new("+/01").expect("valid filter"),
        sub("c2", 2),
    ));
    assert!(router.subscribe(
        &TopicFilter::new("+/+/01").expect("valid filter"),
        sub("c4", 4),
    ));

    assert_eq!(matched_ids(&router, "01/01"), vec!["c2".to_string()]);
}

#[test]
fn tr_095_prop_matches() {
    let mut rng = XorShift64(0x9e37_79b9_7f4a_7c15);

    for case_idx in 0..100 {
        let topic_count = 1 + rng.gen_range(8);
        let topics: Vec<Vec<String>> = (0..topic_count).map(|_| random_topic(&mut rng)).collect();

        let filter_count = 1 + rng.gen_range(topic_count);
        let mut filters = Vec::with_capacity(filter_count);
        let router = Router::new();

        for (idx, topic_levels) in topics.iter().enumerate().take(filter_count) {
            let filter_str = random_filter(&mut rng, topic_levels);
            let filter = TopicFilter::new(filter_str).expect("valid generated filter");
            let client_id = format!("c{idx:02}");
            assert!(router.subscribe(&filter, sub(&client_id, (idx + 1) as u64)));
            filters.push((client_id, filter));
        }

        for levels in &topics {
            let topic_str = levels.join("/");
            let topic = Topic::new(&topic_str).expect("valid generated topic");
            let router_ids = matched_ids(&router, &topic_str);

            let mut expected_ids: Vec<String> = filters
                .iter()
                .filter_map(|(client_id, filter)| {
                    if filter.matches(&topic) {
                        Some(client_id.clone())
                    } else {
                        None
                    }
                })
                .collect();
            expected_ids.sort();

            assert_eq!(
                router_ids, expected_ids,
                "case={case_idx} topic={topic_str}"
            );
        }
    }
}

#[test]
fn tr_095_subscriber_qos_ok() {
    for (raw, expected) in [
        (0u8, QoS::AtMostOnce),
        (1u8, QoS::AtLeastOnce),
        (2u8, QoS::ExactlyOnce),
    ] {
        let qos = QoS::try_from(raw).expect("valid QoS");
        assert_eq!(qos, expected);
        let s = Subscription::new("subscriber", u64::from(raw) + 1, qos);
        assert_eq!(s.qos, expected);
        let decoded = Subscription::decode_options_byte(raw).expect("valid options byte");
        assert_eq!(decoded, (expected, false, false, 0));
    }
}

#[test]
fn tr_095_subscriber_qos_higher_than_two() {
    assert!(QoS::try_from(3).is_err());
    assert!(Subscription::decode_options_byte(3).is_none());
}

#[test]
fn tr_095_with_mqtt5_flags() {
    // Bit 2 = no_local, bit 3 = retain_as_published, bits 4-5 = retain_handling.
    let opts_all = Subscription::encode_options_byte(QoS::ExactlyOnce, true, true, 2);
    assert_eq!(
        Subscription::decode_options_byte(opts_all),
        Some((QoS::ExactlyOnce, true, true, 2))
    );

    let opts_no_local = Subscription::encode_options_byte(QoS::ExactlyOnce, true, false, 0);
    assert_eq!(
        Subscription::decode_options_byte(opts_no_local),
        Some((QoS::ExactlyOnce, true, false, 0))
    );

    let sub_opts = Subscription::with_options("subscriber", 1, QoS::ExactlyOnce, true, true, 2, 42);
    assert!(sub_opts.no_local);
    assert!(sub_opts.retain_as_published);
    assert_eq!(sub_opts.retain_handling, 2);
    assert_eq!(sub_opts.subscription_id, 42);
    assert!(sub_opts.group.is_none());

    let sub_shared = Subscription::shared("subscriber", 2, QoS::ExactlyOnce, "workers");
    assert_eq!(sub_shared.group.as_deref(), Some("workers"));
    assert!(!sub_shared.no_local);
    assert!(!sub_shared.retain_as_published);
}
