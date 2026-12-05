//! Integration tests for TR-057 behaviours in `broker-auth`.

use broker_auth::{Authenticator, MemoryAuth, PasswordAlgorithm, PasswordHashPolicy};
use std::time::Duration;

const BOUNDED_WAIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn tr_057_password_case_sensitive() {
    let auth = MemoryAuth::with_policy(PasswordHashPolicy::for_tests());
    auth.add_user("u-default", b"password")
        .expect("memory-only add_user stores default credential");
    auth.add_user_with_algorithm("u-sha256", b"password", PasswordAlgorithm::Sha256Legacy)
        .expect("memory-only add_user_with_algorithm stores sha256 credential");

    for user in ["u-default", "u-sha256"] {
        let exact = tokio::time::timeout(
            BOUNDED_WAIT,
            auth.authenticate("client-1", Some(user), Some(b"password")),
        )
        .await
        .expect("authenticate completes within bound");
        assert!(exact.is_ok(), "{user} must accept exact-case password");

        for wrong_case in [b"PASSWORD".as_slice(), b"Password".as_slice()] {
            let result = tokio::time::timeout(
                BOUNDED_WAIT,
                auth.authenticate("client-1", Some(user), Some(wrong_case)),
            )
            .await
            .expect("authenticate completes within bound");
            assert!(
                result.is_err(),
                "{user} must reject mismatched-case password"
            );
        }
    }
}
