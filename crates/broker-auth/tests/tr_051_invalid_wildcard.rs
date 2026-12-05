//! Unit-boundary test for invalid wildcard patterns in ACL rules (R-CLASS-C).

use broker_auth::{AclAction, AclRule, AuthError, Authorizer, MemoryAuth};
use broker_protocol::Topic;

#[tokio::test]
async fn tr_051_invalid_wildcard_handling() {
    let auth = MemoryAuth::new();

    // Valid allow rule confirms the authorizer allows matching topics.
    auth.add_rule(AclRule::new("*", AclAction::Publish, "valid/topic", true))
        .expect("memory-only add_rule succeeds");

    // Malformed wildcard patterns are rejected by TopicFilter::new and must not match.
    for invalid_pattern in ["a/#/b", "a/b+", "a/+b/c", ""] {
        auth.add_rule(AclRule::new("*", AclAction::Publish, invalid_pattern, true))
            .expect("memory-only add_rule stores pattern");
    }

    // Trailing catch-all deny ensures non-matching rules deny publish.
    auth.add_rule(AclRule::new("*", AclAction::All, "#", false))
        .expect("memory-only add_rule stores catch-all deny");

    let valid = Topic::new("valid/topic").expect("valid topic");
    let valid_result = auth.authorize_publish("client-1", &valid).await;
    assert!(
        matches!(valid_result, Ok(())),
        "valid allow rule must permit publish, got {valid_result:?}"
    );

    for target in ["a/x/b", "a/b1", "a/xb/c", "any/topic"] {
        let topic = Topic::new(target).expect("valid publish topic");
        let result = auth.authorize_publish("client-1", &topic).await;
        assert!(
            matches!(result, Err(AuthError::PublishDenied(_))),
            "invalid wildcard rule must deny publish to {target}, got {result:?}"
        );
    }
}
