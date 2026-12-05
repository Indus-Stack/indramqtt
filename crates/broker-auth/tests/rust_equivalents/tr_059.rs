//! Integration tests for TR-059 behaviours in `broker-auth`.

use broker_auth::{
    AclAction, AclRule, Authenticator, MemoryAuth, PasswordAlgorithm, PasswordHashPolicy,
    DEFAULT_TENANT_ID,
};
use broker_config::{MqttUser, MqttUsersConf};
use broker_protocol::{Topic, TopicFilter};
use std::time::Duration;

/// Timeout bound for async authentication calls.
/// Reason: hashing and verification run on local CPU; 5 seconds bounds any stall.
const BOUNDED_WAIT: Duration = Duration::from_secs(5);

async fn assert_tenant_authz(
    auth: &MemoryAuth,
    tenant: &str,
    client_id: &str,
    topic: &Topic,
    filter: &TopicFilter,
    expect_allow: bool,
) {
    let pub_res = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authorize_publish_in_tenant(tenant, client_id, topic),
    )
    .await
    .expect("publish authorization completes within bound");
    let sub_res = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authorize_subscribe_in_tenant(tenant, client_id, filter),
    )
    .await
    .expect("subscribe authorization completes within bound");

    assert_eq!(
        pub_res.is_ok(),
        expect_allow,
        "publish authz mismatch for tenant={tenant} client={client_id}"
    );
    assert_eq!(
        sub_res.is_ok(),
        expect_allow,
        "subscribe authz mismatch for tenant={tenant} client={client_id}"
    );
}

#[tokio::test]
async fn tr_059_purge_namespace_rules() {
    let auth = MemoryAuth::with_policy(PasswordHashPolicy::for_tests());
    auth.add_rule(AclRule::new("global-user", AclAction::All, "t", true))
        .expect("default tenant rule stores");
    auth.add_rule_in_tenant("tns1", AclRule::new("u1", AclAction::All, "t", true))
        .expect("tns1 user rule stores");
    auth.add_rule_in_tenant("tns1", AclRule::new("c1", AclAction::Publish, "t", true))
        .expect("tns1 client rule stores");
    auth.add_rule_in_tenant("tns1", AclRule::new("*", AclAction::Publish, "t", true))
        .expect("tns1 wildcard rule stores");
    auth.add_rule_in_tenant("tns2", AclRule::new("u2", AclAction::All, "t", true))
        .expect("tns2 rule stores");

    let topic = Topic::new("t").expect("valid topic");
    let filter = TopicFilter::new("t").expect("valid topic filter");

    assert_eq!(auth.rule_count_in_tenant("tns1"), 3);
    assert_eq!(auth.rule_count_in_tenant("tns2"), 1);
    assert_tenant_authz(&auth, "tns1", "u1", &topic, &filter, true).await;
    assert_tenant_authz(
        &auth,
        DEFAULT_TENANT_ID,
        "global-user",
        &topic,
        &filter,
        true,
    )
    .await;
    assert_tenant_authz(&auth, "tns2", "u2", &topic, &filter, true).await;

    auth.clear_rules_in_tenant("tns1")
        .expect("purge rules for tns1 succeeds");

    assert_eq!(auth.rule_count_in_tenant("tns1"), 0);
    assert!(auth.acl_rules_in_tenant("tns1").is_empty());
    assert_eq!(auth.acl_rules().len(), 1);
    assert_eq!(auth.rule_count_in_tenant("tns2"), 1);
    assert_eq!(auth.acl_rules_in_tenant("tns2").len(), 1);
    assert_tenant_authz(&auth, "tns1", "u1", &topic, &filter, false).await;
    assert_tenant_authz(
        &auth,
        DEFAULT_TENANT_ID,
        "global-user",
        &topic,
        &filter,
        true,
    )
    .await;
    assert_tenant_authz(&auth, "tns2", "u2", &topic, &filter, true).await;

    // Purging an already-empty tenant is idempotent.
    auth.clear_rules_in_tenant("tns1")
        .expect("repeat purge for tns1 is idempotent");
    assert_eq!(auth.rule_count_in_tenant("tns1"), 0);
    assert_tenant_authz(&auth, "tns1", "u1", &topic, &filter, false).await;
    assert_tenant_authz(&auth, "tns2", "u2", &topic, &filter, true).await;

    auth.clear_rules_in_tenant("tns2")
        .expect("purge rules for tns2 succeeds");
    assert_eq!(auth.rule_count_in_tenant("tns2"), 0);
    assert_tenant_authz(&auth, "tns2", "u2", &topic, &filter, false).await;
}

#[tokio::test]
async fn tr_059_hash_bcrypt_known_vector() {
    let conf = MqttUsersConf {
        users: vec![MqttUser {
            username: "bcrypt-vec".to_string(),
            password_hash: "$2b$12$wtY3h20mUjjmeaClpqZVvehyw7F.V78F3rbK2xDkCzRTMi6pmfUB6"
                .to_string(),
            max_connections: None,
            max_publish_rate: None,
            max_publish_burst: None,
        }],
        acls: Vec::new(),
        tenants: Vec::new(),
    };
    let auth = MemoryAuth::from_snapshot(&conf);

    let ok = tokio::time::timeout(
        BOUNDED_WAIT,
        auth.authenticate("c-1", Some("bcrypt-vec"), Some(b"password")),
    )
    .await
    .expect("bcrypt verification completes within bound");
    assert!(ok.is_ok(), "known bcrypt vector must verify");

    for wrong in [b"wrongpass".as_slice(), b"PASSWORD".as_slice()] {
        let res = tokio::time::timeout(
            BOUNDED_WAIT,
            auth.authenticate("c-1", Some("bcrypt-vec"), Some(wrong)),
        )
        .await
        .expect("bcrypt rejection completes within bound");
        assert!(res.is_err(), "wrong password must fail closed");
    }
}

#[test]
fn tr_059_hash_data_sha256_known_vector() {
    let auth = MemoryAuth::with_policy(PasswordHashPolicy::for_tests());
    auth.add_user_with_algorithm("sha-vec", b"password", PasswordAlgorithm::Sha256Legacy)
        .expect("sha256 user stores");
    let stored = auth
        .verifier_string("sha-vec")
        .expect("verifier string present");
    assert_eq!(
        stored,
        "5e884898da28047151d0e56f8dc6292773603d0d6aabbdd62a11ef721d1542d8"
    );
}
