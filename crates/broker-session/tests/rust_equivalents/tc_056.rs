//! Integration tests for session metadata, connect enrichment, lazy quotas, and teardown.

use std::sync::atomic::Ordering;
use std::time::Instant;

use broker_protocol::{QoS, Topic, TopicFilter};
use broker_session::quota_store::{compute_burst, quota_key, AcquireSlot};
use broker_session::tenant::{
    ConnectContext, TenantRegistry, TenantRule, DEFAULT_TENANT_ID, TENANT_ATTRIBUTE_NAME,
};
use broker_session::{
    ConnectBindMeta, CredentialAclRule, InflightMessage, Qos2InboundEntry, QueuedMessage,
    SessionManager, StoredV5Props, StoredWill, SubscriptionOptions, DEFAULT_CLIENT_MAX_PACKET_SIZE,
    DEFAULT_CLIENT_RECEIVE_MAXIMUM, DEFAULT_REQUEST_PROBLEM_INFO, DEFAULT_SESSION_EXPIRY_SECS,
    SESSION_EXPIRY_NEVER,
};
use bytes::Bytes;

/// Parse a topic string or fail the test with a clear message.
fn parse_topic(raw: &str) -> Topic {
    match Topic::new(raw.to_string()) {
        Ok(topic) => topic,
        Err(err) => panic!("topic '{raw}' must parse: {err}"),
    }
}

/// Parse a topic filter string or fail the test with a clear message.
fn parse_filter(raw: &str) -> TopicFilter {
    match TopicFilter::new(raw.to_string()) {
        Ok(filter) => filter,
        Err(err) => panic!("topic filter '{raw}' must parse: {err}"),
    }
}

/// Build a QoS 1 last-will record for session metadata and teardown checks.
fn make_will(topic: &str, payload: &[u8]) -> StoredWill {
    StoredWill {
        tenant: String::new(),
        topic: parse_topic(topic),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::copy_from_slice(payload),
        will_delay_interval: 0,
        payload_format: 1,
        message_expiry: None,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: Vec::new(),
    }
}

/// Build a QoS 1 offline queue entry with default MQTT 5 properties.
fn make_queued(topic: &str, payload: &[u8]) -> QueuedMessage {
    QueuedMessage {
        topic: parse_topic(topic),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::copy_from_slice(payload),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        shared_group: None,
        from_rule: false,
    }
}

/// Verify summary client info projection and direct session metadata reads.
///
/// The summary omits will, peer address, identity, and subscription options.
/// Direct session lookup retains all full attributes and static bounds.
#[test]
fn tc_056_client_info_summary_and_direct_session_metadata() {
    let manager = SessionManager::new_with_all_limits(Some(128), 32, 64, 180);
    manager.set_max_subscriptions(16);
    manager.set_max_awaiting_rel(24);

    let (session, present, swept, stale_conn) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "client-info-1",
        false,
        None,
        5,
        300,
        40,
        4096,
        Some(ConnectBindMeta {
            conn_id: 101,
            username: Some("alice".to_string()),
            verified_username: Some("alice".to_string()),
            is_superuser: false,
            peerhost: Some("127.0.0.1".to_string()),
            keepalive_secs: 30,
            client_alias_max: 4,
            will: Some(make_will("will/topic", b"goodbye")),
        }),
    );
    assert!(!present);
    assert!(swept.is_empty());
    assert_eq!(stale_conn, None);

    let opts = SubscriptionOptions::new(QoS::AtLeastOnce, 1, 1, 2);
    manager.add_subscription_with_options(
        "client-info-1",
        parse_filter("t"),
        opts.qos,
        opts.nl,
        opts.rap,
        opts.rh,
    );
    assert!(manager.queue_offline("client-info-1", make_queued("t", b"queued")));

    let Some(summary) = manager.client_info("client-info-1") else {
        panic!("bound client must return a ClientInfo summary");
    };
    assert_eq!(summary.client_id, "client-info-1");
    assert_eq!(summary.tenant_id, DEFAULT_TENANT_ID);
    assert_eq!(summary.session_id, session.id.0);
    assert_eq!(summary.conn_id, Some(101));
    assert_eq!(summary.keepalive_secs, 30);
    assert!(!summary.clean_start);
    assert!(summary.connected);
    assert_eq!(summary.queued, 1);
    assert_eq!(summary.subscriptions, vec!["t".to_string()]);
    assert_eq!(
        manager.client_info_in_tenant(DEFAULT_TENANT_ID, "client-info-1"),
        Some(summary)
    );
    assert_eq!(manager.client_info("absent-client"), None);
    assert_eq!(
        manager.client_info_in_tenant("tenant-other", "client-info-1"),
        None
    );

    let Some(by_conn) = manager.session_for_conn(101) else {
        panic!("live conn_id must resolve to its session");
    };
    assert_eq!(by_conn.id, session.id);
    assert!(by_conn.has_will());
    {
        let will_guard = by_conn.last_will.read();
        let Some(will) = will_guard.as_ref() else {
            panic!("direct session read must retain stored will");
        };
        assert_eq!(will.tenant, DEFAULT_TENANT_ID);
        assert_eq!(will.topic.as_str(), "will/topic");
        assert_eq!(will.payload, Bytes::from_static(b"goodbye"));
    }
    assert_eq!(by_conn.username.read().as_deref(), Some("alice"));
    assert_eq!(by_conn.verified_username().as_deref(), Some("alice"));
    assert!(!by_conn.verified_is_superuser.load(Ordering::Relaxed));
    assert_eq!(by_conn.peerhost.read().as_deref(), Some("127.0.0.1"));
    assert_eq!(
        by_conn
            .subscriptions
            .read()
            .get(&parse_filter("t"))
            .copied(),
        Some(opts)
    );
    assert!(by_conn.connected_at_ms.read().is_some());
    assert!(!by_conn.drops_state_at_disconnect());
    assert_eq!(by_conn.max_inflight(), 32);
    assert_eq!(by_conn.max_spill(), 64);
    assert_eq!(by_conn.max_awaiting_rel(), 24);
    assert_eq!(by_conn.session_expiry(), 300);
    assert_eq!(manager.max_offline_queue(), Some(128));
    assert_eq!(manager.max_subscriptions(), 16);
    assert_eq!(manager.await_rel_timeout(), 180);
}

/// Verify connect bind enriches client tenant, identity, peer address, and ACLs.
///
/// Resuming with omitted optional fields keeps prior username and peer address.
/// Generation-guarded ACL updates reject stale connections and stale generations.
#[test]
fn tc_056_connect_bind_enriches_client_identity_tenant_and_acls() {
    let registry = TenantRegistry::new();
    let rule = TenantRule::new("tcp", TENANT_ATTRIBUTE_NAME, "org-${username}");
    if let Err(err) = registry.replace(vec![rule]) {
        panic!("valid tenant rule must install: {err}");
    }

    let tcp_ctx = ConnectContext {
        client_id: "c-enrich".to_string(),
        username: Some("alice".to_string()),
        peer_host: Some("10.0.0.9".to_string()),
        listener: "tcp".to_string(),
        cert_cn: None,
        cert_subject: None,
        cert_sans: Vec::new(),
        user_properties: None,
    };
    let assigned_tenant = registry.assign(&tcp_ctx);
    assert_eq!(assigned_tenant, "org-alice");

    let ws_ctx = ConnectContext {
        listener: "ws".to_string(),
        ..tcp_ctx
    };
    assert_eq!(registry.assign(&ws_ctx), DEFAULT_TENANT_ID);

    let initial_acls = vec![CredentialAclRule {
        topic_pattern: "org/alice/#".to_string(),
        action: 0,
        allow: true,
    }];
    let manager = SessionManager::new();
    let (session, present, swept, stale_conn) = manager.connect_bind_v5_in_tenant_with_acls(
        &assigned_tenant,
        "c-enrich",
        false,
        Some(Some("alice")),
        5,
        120,
        16,
        4096,
        Some(ConnectBindMeta {
            conn_id: 201,
            username: Some("alice".to_string()),
            verified_username: Some("alice".to_string()),
            is_superuser: true,
            peerhost: Some("10.0.0.9".to_string()),
            keepalive_secs: 45,
            client_alias_max: 2,
            will: None,
        }),
        Some(initial_acls.clone()),
    );
    assert!(!present);
    assert!(swept.is_empty());
    assert_eq!(stale_conn, None);
    assert_eq!(session.tenant_id.read().as_str(), "org-alice");
    assert!(!session.tenant_is_default.load(Ordering::Relaxed));
    assert_eq!(session.username.read().as_deref(), Some("alice"));
    assert_eq!(session.verified_username().as_deref(), Some("alice"));
    assert!(session.verified_is_superuser.load(Ordering::Relaxed));
    assert_eq!(session.peerhost.read().as_deref(), Some("10.0.0.9"));
    assert_eq!(session.bind_generation(), 1);
    assert_eq!(session.credential_acls_snapshot(), Some(initial_acls));

    let (resumed, present_resume, swept_resume, stale_resume) = manager
        .connect_bind_v5_in_tenant_with_acls(
            &assigned_tenant,
            "c-enrich",
            false,
            Some(Some("alice")),
            5,
            120,
            16,
            4096,
            Some(ConnectBindMeta {
                conn_id: 202,
                username: None,
                verified_username: Some("alice".to_string()),
                is_superuser: false,
                peerhost: None,
                keepalive_secs: 60,
                client_alias_max: 3,
                will: None,
            }),
            None,
        );
    assert!(present_resume);
    assert!(swept_resume.is_empty());
    assert_eq!(stale_resume, Some(201));
    assert_eq!(resumed.id, session.id);
    assert_eq!(resumed.username.read().as_deref(), Some("alice"));
    assert_eq!(resumed.peerhost.read().as_deref(), Some("10.0.0.9"));
    assert_eq!(resumed.verified_username().as_deref(), Some("alice"));
    assert!(!resumed.verified_is_superuser.load(Ordering::Relaxed));
    assert_eq!(resumed.bind_generation(), 2);
    assert_eq!(resumed.credential_acls_snapshot(), None);

    let updated_acls = vec![CredentialAclRule {
        topic_pattern: "org/alice/telemetry".to_string(),
        action: 2,
        allow: true,
    }];
    assert!(!resumed.set_credential_acls_for_conn(201, 2, Some(updated_acls.clone())));
    assert!(!resumed.set_credential_acls_for_conn(202, 1, Some(updated_acls.clone())));
    assert_eq!(resumed.credential_acls_snapshot(), None);
    assert!(resumed.set_credential_acls_for_conn(202, 2, Some(updated_acls.clone())));
    assert_eq!(resumed.credential_acls_snapshot(), Some(updated_acls));
}

/// Verify connect bind enriches and caps protocol and connection parameters.
///
/// MQTT 5 binds clamp expiry and floor receive maximum to one.
/// MQTT 3.1.1 binds restore non-v5 defaults for v5-only fields.
#[test]
fn tc_056_connect_bind_enriches_and_caps_connection_parameters() {
    let manager = SessionManager::new();
    manager.set_max_topic_alias(12);
    manager.set_max_session_expiry_secs(300);

    assert_eq!(manager.cap_session_expiry(120), 120);
    assert_eq!(manager.cap_session_expiry(900), 300);
    assert_eq!(manager.cap_session_expiry(SESSION_EXPIRY_NEVER), 300);

    let (v5_session, present, _, _) = manager.connect_bind_v5_in_tenant(
        "tenant-conn",
        "conn-v5",
        true,
        None,
        5,
        900,
        0,
        8192,
        Some(ConnectBindMeta {
            conn_id: 301,
            username: Some("u-v5".to_string()),
            verified_username: None,
            is_superuser: false,
            peerhost: Some("192.0.2.5".to_string()),
            keepalive_secs: 30,
            client_alias_max: 6,
            will: Some(make_will("will/v5", b"bye")),
        }),
    );
    assert!(!present);
    assert_eq!(v5_session.protocol_version(), 5);
    assert_eq!(v5_session.session_expiry(), 300);
    assert_eq!(v5_session.client_receive_maximum(), 1);
    assert_eq!(v5_session.client_max_packet_size(), 8192);
    assert_eq!(*v5_session.keepalive_secs.read(), 30);
    assert_eq!(v5_session.inbound_alias_max(), 12);
    assert_eq!(v5_session.outbound_alias_max(), 6);
    assert_eq!(*v5_session.conn_id.read(), Some(301));
    assert_eq!(v5_session.peerhost.read().as_deref(), Some("192.0.2.5"));
    assert!(v5_session.connected_at_ms.read().is_some());
    assert_eq!(
        v5_session.request_problem_info(),
        DEFAULT_REQUEST_PROBLEM_INFO
    );
    v5_session.set_request_problem_info(false);
    assert!(!v5_session.request_problem_info());
    {
        let will_guard = v5_session.last_will.read();
        let Some(will) = will_guard.as_ref() else {
            panic!("bound v5 session must carry stamped will");
        };
        assert_eq!(will.tenant, "tenant-conn");
    }

    let (v4_session, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "conn-v4",
        false,
        None,
        5,
        180,
        12,
        4096,
        Some(ConnectBindMeta {
            conn_id: 302,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 20,
            client_alias_max: 5,
            will: None,
        }),
    );
    v4_session.set_request_problem_info(false);
    assert!(!v4_session.request_problem_info());

    let (v4_rebound, v4_present, _, stale) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "conn-v4",
        false,
        None,
        4,
        180,
        12,
        4096,
        Some(ConnectBindMeta {
            conn_id: 303,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 40,
            client_alias_max: 0,
            will: None,
        }),
    );
    assert!(v4_present);
    assert_eq!(stale, Some(302));
    assert_eq!(v4_rebound.protocol_version(), 4);
    assert_eq!(v4_rebound.session_expiry(), DEFAULT_SESSION_EXPIRY_SECS);
    assert_eq!(
        v4_rebound.client_receive_maximum(),
        DEFAULT_CLIENT_RECEIVE_MAXIMUM
    );
    assert_eq!(
        v4_rebound.client_max_packet_size(),
        DEFAULT_CLIENT_MAX_PACKET_SIZE
    );
    assert_eq!(
        v4_rebound.request_problem_info(),
        DEFAULT_REQUEST_PROBLEM_INFO
    );
    assert_eq!(*v4_rebound.keepalive_secs.read(), 40);
    assert_eq!(v4_rebound.outbound_alias_max(), 0);

    manager.set_max_session_expiry_secs(0);
    assert_eq!(manager.cap_session_expiry(60), 0);
    assert_eq!(
        manager.cap_session_expiry(SESSION_EXPIRY_NEVER),
        SESSION_EXPIRY_NEVER
    );

    manager.set_max_session_expiry_secs(u64::from(u32::MAX));
    assert_eq!(manager.cap_session_expiry(600), 600);
}

/// Verify publish rate buckets materialize lazily and reject over-quota traffic.
///
/// The key table stays empty before publish under unlimited connection slots.
/// The first rate-limited publish creates one bucket and enforces the limit.
#[test]
fn tc_056_quota_bucket_materializes_lazily_and_enforces_publish_rate() {
    let manager = SessionManager::new();
    let quota = manager.quota();
    quota.configure(0, 1, 1.0, 65_535);
    assert_eq!(quota.default_max_connections(), None);
    assert_eq!(quota.default_max_publish_rate(), 1);
    assert_eq!(quota.burst_multiplier(), 1.0);

    let (_session, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "lazy-build-1",
        true,
        None,
        5,
        0,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 401,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 30,
            client_alias_max: 0,
            will: None,
        }),
    );
    let key = quota_key(None, "lazy-build-1");
    assert_eq!(key, "lazy-build-1");
    assert_eq!(quota_key(Some("alice"), "lazy-build-1"), "alice");
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, key, quota.default_max_connections()),
        AcquireSlot::Unlimited
    );
    assert_eq!(quota.tracked_keys(), 0);

    let rate = quota.default_max_publish_rate();
    let burst = compute_burst(rate, quota.burst_multiplier());
    assert_eq!(burst, 1);

    assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, key, rate, burst));
    assert_eq!(quota.tracked_keys(), 1);
    assert!(!quota.check_publish_budget(DEFAULT_TENANT_ID, key, rate, burst));
    assert_eq!(quota.tracked_keys(), 1);

    assert!(manager.check_publish_budget("lazy-build-1", 1, 1));
    assert!(!manager.check_publish_budget("lazy-build-1", 1, 1));
}

/// Verify runtime rate updates apply after unlimited publishes without container build.
///
/// Unlimited publishes pass while keeping zero tracked keys in the quota table.
/// Configuring a tight rate materializes and enforces the new limit at once.
#[test]
fn tc_056_quota_hot_update_from_unlimited_enforces_and_resets_rate() {
    let manager = SessionManager::new();
    let quota = manager.quota();
    quota.configure(0, 0, 1.0, 65_535);
    assert_eq!(quota.default_max_publish_rate(), 0);

    for _ in 0..3 {
        assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, "hot-user", 0, 0));
    }
    assert_eq!(quota.tracked_keys(), 0);

    quota.configure(0, 1, 1.0, 65_535);
    let rate_tight = quota.default_max_publish_rate();
    let burst_tight = compute_burst(rate_tight, quota.burst_multiplier());
    assert_eq!((rate_tight, burst_tight), (1, 1));
    assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, "hot-user", rate_tight, burst_tight));
    assert_eq!(quota.tracked_keys(), 1);
    assert!(!quota.check_publish_budget(DEFAULT_TENANT_ID, "hot-user", rate_tight, burst_tight));

    quota.configure(0, 2, 1.5, 65_535);
    let rate_wider = quota.default_max_publish_rate();
    let burst_wider = compute_burst(rate_wider, quota.burst_multiplier());
    assert_eq!((rate_wider, burst_wider), (2, 3));
    assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, "hot-user", rate_wider, burst_wider));
    assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, "hot-user", rate_wider, burst_wider));
    assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, "hot-user", rate_wider, burst_wider));
    assert!(!quota.check_publish_budget(DEFAULT_TENANT_ID, "hot-user", rate_wider, burst_wider));
    assert_eq!(quota.tracked_keys(), 1);

    quota.configure(0, 0, 1.0, 65_535);
    assert!(quota.check_publish_budget(
        DEFAULT_TENANT_ID,
        "hot-user",
        quota.default_max_publish_rate(),
        0,
    ));

    assert!(manager.check_publish_budget_in_tenant("t-a", "same-cid", 1, 1));
    assert!(!manager.check_publish_budget_in_tenant("t-a", "same-cid", 1, 1));
    assert!(manager.check_publish_budget_in_tenant("t-b", "same-cid", 1, 1));
    assert!(!manager.check_publish_budget_in_tenant("t-b", "same-cid", 1, 1));

    assert!(manager.check_publish_budget_in_tenant("t-a", "same-cid", 1, 3));
    assert!(manager.check_publish_budget_in_tenant("t-a", "same-cid", 1, 3));
    assert!(manager.check_publish_budget_in_tenant("t-a", "same-cid", 1, 3));
    assert!(!manager.check_publish_budget_in_tenant("t-a", "same-cid", 1, 3));
    assert!(!manager.check_publish_budget_in_tenant("t-b", "same-cid", 1, 1));
}

/// Verify non-publish activity never materializes a publish token bucket.
///
/// Unlimited connects and zero-rate checks keep zero tracked keys.
/// Slot-tracked sessions with unused buckets evict cleanly on unbind.
#[test]
fn tc_056_quota_stays_absent_without_rate_limited_publish() {
    let manager = SessionManager::new();
    let quota = manager.quota();
    quota.configure(0, 0, 1.0, 65_535);

    let (_quiet, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "quiet-client",
        true,
        None,
        5,
        0,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 600,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 30,
            client_alias_max: 0,
            will: None,
        }),
    );
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, "quiet-client", None),
        AcquireSlot::Unlimited
    );
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, "quiet-client", Some(0)),
        AcquireSlot::Unlimited
    );
    assert!(manager.client_info("quiet-client").is_some());
    assert_eq!(
        manager.active_client_ids(),
        vec!["quiet-client".to_string()]
    );
    assert_eq!(manager.connected_count(), 1);
    assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, "quiet-client", 0, 1));
    assert_eq!(quota.tracked_keys(), 0);

    let (slot_quiet, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "slot-quiet",
        true,
        None,
        5,
        0,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 601,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 30,
            client_alias_max: 0,
            will: None,
        }),
    );
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, "slot-quiet", Some(2)),
        AcquireSlot::Acquired
    );
    slot_quiet.set_quota_slot_key(Some("slot-quiet".to_string()));
    assert_eq!(quota.tracked_keys(), 1);
    assert!(manager.client_info("slot-quiet").is_some());
    assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, "slot-quiet", 0, 1));
    let _ = manager.unbind_connection("slot-quiet", 601);
    assert_eq!(quota.tracked_keys(), 0);

    let (slot_active, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "slot-active",
        true,
        None,
        5,
        0,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 602,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 30,
            client_alias_max: 0,
            will: None,
        }),
    );
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, "slot-active", Some(2)),
        AcquireSlot::Acquired
    );
    slot_active.set_quota_slot_key(Some("slot-active".to_string()));
    assert_eq!(quota.tracked_keys(), 1);
    assert!(quota.check_publish_budget(DEFAULT_TENANT_ID, "slot-active", 1, 1));
    let _ = manager.unbind_connection("slot-active", 602);
    assert_eq!(quota.tracked_keys(), 1);
}

/// Verify subscribing to wildcard filters never materializes a publish quota bucket.
///
/// Unlimited connections stay at zero tracked keys across subscribe and unsubscribe.
/// Slot-tracked connections retain an unused bucket that evicts on unbind.
#[test]
fn tc_056_quota_stays_absent_on_wildcard_subscribe() {
    let manager = SessionManager::new();
    let quota = manager.quota();
    quota.configure(0, 1, 1.0, 65_535);

    let (_sub_quiet, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "sub-quiet",
        true,
        None,
        5,
        0,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 701,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 30,
            client_alias_max: 0,
            will: None,
        }),
    );
    assert_eq!(
        quota.acquire_connection(
            DEFAULT_TENANT_ID,
            "sub-quiet",
            quota.default_max_connections()
        ),
        AcquireSlot::Unlimited
    );
    assert_eq!(quota.tracked_keys(), 0);

    let default_opts = SubscriptionOptions::new(QoS::AtMostOnce, 0, 0, 0);
    manager.add_subscription_with_options_in_tenant(
        DEFAULT_TENANT_ID,
        "sub-quiet",
        parse_filter("+"),
        default_opts.qos,
        default_opts.nl,
        default_opts.rap,
        default_opts.rh,
    );
    manager.add_subscription("sub-quiet", parse_filter("sensors/+"), QoS::AtMostOnce);

    let mut filters: Vec<String> = manager
        .subscription_filters("sub-quiet")
        .into_iter()
        .map(|f| f.as_str().to_string())
        .collect();
    filters.sort();
    assert_eq!(filters, vec!["+".to_string(), "sensors/+".to_string()]);
    assert!(manager
        .global_subscriptions()
        .iter()
        .any(|sub| sub.client_id == "sub-quiet"
            && sub.filter.as_str() == "+"
            && sub.options == default_opts));
    assert_eq!(quota.tracked_keys(), 0);

    let (sub_tracked, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "sub-tracked",
        true,
        None,
        5,
        0,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 702,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 30,
            client_alias_max: 0,
            will: None,
        }),
    );
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, "sub-tracked", Some(2)),
        AcquireSlot::Acquired
    );
    sub_tracked.set_quota_slot_key(Some("sub-tracked".to_string()));
    assert_eq!(quota.tracked_keys(), 1);
    manager.add_subscription_with_options_in_tenant(
        DEFAULT_TENANT_ID,
        "sub-tracked",
        parse_filter("+"),
        default_opts.qos,
        default_opts.nl,
        default_opts.rap,
        default_opts.rh,
    );
    assert_eq!(manager.subscription_filters("sub-tracked").len(), 1);

    let swept = manager.unbind_connection("sub-tracked", 702);
    assert_eq!(swept.len(), 1);
    assert_eq!(swept[0].as_str(), "+");
    assert_eq!(quota.tracked_keys(), 0);

    manager.remove_subscription("sub-quiet", &parse_filter("+"));
    assert_eq!(manager.subscription_filters("sub-quiet").len(), 1);
    assert_eq!(quota.tracked_keys(), 0);
}

/// Verify teardown cleans stateless sessions, preserves durable state, and isolates stale unbinds.
///
/// Clean detach clears queues, aliases, slots, and buckets and removes the session.
/// Durable detach consumes a will once while retaining subscriptions and queues.
#[test]
fn tc_056_session_terminate_cleans_stateless_preserves_durable_and_releases_slots() {
    let manager = SessionManager::new();
    let quota = manager.quota();

    // Clean stateless session teardown.
    let (clean, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "term-clean",
        true,
        None,
        5,
        0,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 801,
            username: Some("u-clean".to_string()),
            verified_username: None,
            is_superuser: false,
            peerhost: Some("127.0.0.1".to_string()),
            keepalive_secs: 30,
            client_alias_max: 2,
            will: Some(make_will("will/clean", b"suppressed")),
        }),
    );
    assert!(manager.acquire_connection_slot("u-clean", Some(1)));
    assert!(!manager.acquire_connection_slot("u-clean", Some(1)));
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, "u-clean", Some(1)),
        AcquireSlot::Acquired
    );
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, "u-clean", Some(1)),
        AcquireSlot::Refused
    );
    clean.set_quota_slot_key(Some("u-clean".to_string()));
    manager.add_subscription("term-clean", parse_filter("clean/t"), QoS::AtLeastOnce);
    assert_eq!(
        clean.register_inbound_alias(1, parse_topic("clean/a")),
        Ok(())
    );
    assert!(clean.track_inflight(InflightMessage {
        packet_id: 1,
        topic: parse_topic("clean/t"),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(b"m1"),
        enqueued_at: Instant::now(),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    }));
    assert!(clean.store_qos2_inbound(
        2,
        Qos2InboundEntry {
            topic: parse_topic("clean/q2"),
            retain: false,
            arrival_at: Instant::now(),
            payload: Bytes::from_static(b"q2"),
            v5_format: 0,
            v5_expiry: None,
            v5_users: Vec::new(),
        }
    ));
    assert!(manager.check_publish_budget("term-clean", 1, 1));
    assert!(!manager.check_publish_budget("term-clean", 1, 1));

    let Some(suppressed_will) = clean.take_last_will() else {
        panic!("clean session must hold its registered will before disconnect");
    };
    assert_eq!(suppressed_will.topic.as_str(), "will/clean");
    assert!(clean.take_last_will().is_none());

    let clean_swept = manager.unbind_connection("term-clean", 801);
    assert_eq!(clean_swept.len(), 1);
    assert_eq!(clean_swept[0].as_str(), "clean/t");
    assert!(!*clean.connected.read());
    assert_eq!(*clean.conn_id.read(), None);
    assert!(clean.ended_at_ms.read().is_some());
    assert_eq!(clean.inbound_alias_len(), 0);
    assert_eq!(clean.inflight_len(), 0);
    assert_eq!(clean.qos2_inbound_len(), 0);
    assert!(manager.get("term-clean").is_none());
    assert!(manager.session_for_conn(801).is_none());
    assert_eq!(manager.connected_count(), 0);
    assert!(manager.acquire_connection_slot("u-clean", Some(1)));
    assert_eq!(
        quota.acquire_connection(DEFAULT_TENANT_ID, "u-clean", Some(1)),
        AcquireSlot::Acquired
    );
    assert!(manager.check_publish_budget("term-clean", 1, 1));
    assert!(manager.unbind_connection("term-clean", 801).is_empty());
    assert_eq!(manager.connected_count(), 0);

    // Durable session ungraceful detach.
    let (durable, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "term-durable",
        false,
        None,
        5,
        300,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 802,
            username: Some("u-durable".to_string()),
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 30,
            client_alias_max: 2,
            will: Some(make_will("will/drop", b"lost")),
        }),
    );
    manager.add_subscription("term-durable", parse_filter("durable/t"), QoS::AtLeastOnce);
    assert_eq!(
        durable.register_inbound_alias(1, parse_topic("durable/a")),
        Ok(())
    );
    assert!(durable.track_inflight(InflightMessage {
        packet_id: 1,
        topic: parse_topic("durable/t"),
        qos: QoS::AtLeastOnce,
        retain: false,
        payload: Bytes::from_static(b"d1"),
        enqueued_at: Instant::now(),
        publish_at_ms: None,
        message_expiry_interval: None,
        v5_props: StoredV5Props::default(),
        from_rule: false,
    }));
    assert!(manager.queue_offline("term-durable", make_queued("durable/t", b"off1")));
    assert!(manager.check_publish_budget("term-durable", 1, 1));
    assert!(!manager.check_publish_budget("term-durable", 1, 1));

    let Some(fired_will) = durable.take_will() else {
        panic!("durable session must return its will once on ungraceful detach");
    };
    assert_eq!(fired_will.topic.as_str(), "will/drop");
    assert_eq!(fired_will.payload, Bytes::from_static(b"lost"));
    assert!(durable.take_will().is_none());
    assert!(!durable.has_will());

    let durable_swept = manager.unbind_connection("term-durable", 802);
    assert!(durable_swept.is_empty());
    assert!(!*durable.connected.read());
    assert_eq!(*durable.conn_id.read(), None);
    assert!(durable.ended_at_ms.read().is_some());
    assert_eq!(durable.inbound_alias_len(), 0);
    assert_eq!(durable.inflight_len(), 1);
    assert_eq!(durable.offline_len(), 1);
    assert_eq!(manager.subscription_filters("term-durable").len(), 1);
    assert!(manager.get("term-durable").is_some());
    assert!(manager.session_for_conn(802).is_none());
    assert_eq!(manager.connected_count(), 0);
    assert!(manager.check_publish_budget("term-durable", 1, 1));

    // Superseded replacement detaches the prior binding safely.
    let (old_sess, _, _, _) = manager.connect_bind_v5_in_tenant(
        DEFAULT_TENANT_ID,
        "term-kicked",
        true,
        None,
        5,
        0,
        10,
        0,
        Some(ConnectBindMeta {
            conn_id: 803,
            username: None,
            verified_username: None,
            is_superuser: false,
            peerhost: None,
            keepalive_secs: 30,
            client_alias_max: 0,
            will: None,
        }),
    );
    manager.add_subscription("term-kicked", parse_filter("kick/old"), QoS::AtMostOnce);

    let (new_sess, kicked_present, kicked_swept, superseded_conn) = manager
        .connect_bind_v5_in_tenant(
            DEFAULT_TENANT_ID,
            "term-kicked",
            true,
            None,
            5,
            0,
            10,
            0,
            Some(ConnectBindMeta {
                conn_id: 804,
                username: None,
                verified_username: None,
                is_superuser: false,
                peerhost: None,
                keepalive_secs: 30,
                client_alias_max: 0,
                will: None,
            }),
        );
    assert!(!kicked_present);
    assert_eq!(superseded_conn, Some(803));
    assert_eq!(kicked_swept.len(), 1);
    assert_eq!(kicked_swept[0].as_str(), "kick/old");
    assert_ne!(old_sess.id, new_sess.id);
    assert!(!*old_sess.connected.read());
    assert_eq!(*old_sess.conn_id.read(), None);
    assert!(manager.session_for_conn(803).is_none());
    assert_eq!(
        manager.session_for_conn(804).map(|s| s.id),
        Some(new_sess.id)
    );
    assert_eq!(manager.connected_count(), 1);

    assert!(manager.unbind_connection("term-kicked", 803).is_empty());
    assert!(*new_sess.connected.read());
    assert_eq!(*new_sess.conn_id.read(), Some(804));
    assert_eq!(manager.connected_count(), 1);
}
