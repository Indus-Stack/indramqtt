VERDICT: accept

FILES READ:
/work/team/migration/RULEBOOK.md
/work/team/harness/LESSONS.md
/work/team/parity/REVIEW-BRIEF.md
/work/team/tickets/TA-101-mqtt-conformance.md
/work/state/TA-101-arbiter0.log
/work/state/TA-101.pre.log
/work/team/tickets/rows/TA-101.tsv
/crates/broker-node/tests/conformance/main.rs
/crates/broker-node/tests/conformance/ta_101.rs
/work/team/plan/reports/TA-101-REPORT.md
/crates/broker-node/tests/conformance/support.rs

REACHABILITY:
none

PROOF:
case 1: test=ta_034_authn_not_configured_missing_chain_anonymous_policy at crates/broker-node/tests/conformance/ta_034.rs:383-404 :: production=real MQTT CONNECT socket with allow_anonymous flag :: failure=broker incorrectly rejects anonymous CONNECT when allow_anonymous=true
case 2: test=ta_034_authn_not_configured_missing_chain_anonymous_policy at crates/broker-node/tests/conformance/ta_034.rs:357-380 + webhook_outage_fails_closed_through_broker at crates/broker-node/src/tests/authn_webhook.rs:97 :: production=real MQTT CONNECT socket + webhook :: failure=broker fails to fail-closed on webhook outage
case 3: test=ta_101_auth_connect_multi_chain_order at crates/broker-node/tests/conformance/ta_101.rs:204 :: production=real MQTT CONNECT socket :: failure=broker authz chain order bug causes wrong CONNACK code
case 4: test=ta_101_auth_connect_simple_webhook at crates/broker-node/tests/conformance/ta_101.rs:342 :: production=real MQTT CONNECT socket :: failure=webhook auth logic bug
case 5: test=ta_101_publish_two_authorizers_evaluated at crates/broker-node/tests/conformance/ta_101.rs:392 :: production=real MQTT socket + PUBLISH :: failure=authorizer evaluation order bug
case 6: test=ta_101_publish_auth_provider_empty_default_allows at crates/broker-node/tests/conformance/ta_101.rs:489 :: production=real MQTT socket + PUBLISH :: failure=empty rules not delivered
case 7: no test :: N/A :: N/A - no IncomingPublishesSkipRest extension hook API exists in IndraMQTT
case 8: test=ta_101_publish_no_auth_available_delivers at crates/broker-node/tests/conformance/ta_101.rs:530 :: production=real MQTT socket + PUBLISH :: failure=publishes not delivered without authz rules
case 9: no test :: N/A :: N/A - no IncomingPublishesSkipRest extension hook API exists in IndraMQTT
case 10: test=ta_101_publish_invalid_wildcard_topic_closes_client at crates/broker-node/tests/conformance/ta_101.rs:561 :: production=real MQTT socket + PUBLISH to wildcard topic :: failure=wildcard topic close bug
case 11: test=ta_101_subscribe_auth_provider_empty_default_allows at crates/broker-node/tests/conformance/ta_101.rs:602 :: production=real MQTT socket + SUBSCRIBE :: failure=empty rules not granted for subscribe
case 12: test=ta_101_subscribe_no_auth_available_delivers at crates/broker-node/tests/conformance/ta_101.rs:637 :: production=real MQTT socket + SUBSCRIBE :: failure=subscriptions not granted without authz rules
case 13: test=ta_101_subscribe_3_topics_denied_disconnects_mqtt3 at crates/broker-node/tests/conformance/ta_101.rs:664 :: production=real MQTT socket + SUBSCRIBE :: failure=denied subscribe doesn't close socket
case 14: test=ta_101_subscribe_3_topics_denied_disconnects_mqtt5 at crates/broker-node/tests/conformance/ta_101.rs:707 :: production=real MQTT socket + SUBSCRIBE :: failure=v5 denied subscribe doesn't send DISCONNECT 0x87
case 15: test=webhook_empty_endpoint_fails_closed_without_network at crates/broker-auth/src/webhook.rs:844 + ta_098_publish_webhook_timeout_mqtt3_puback_and_drops at crates/broker-node/tests/conformance/ta_098.rs:319 :: production=webhook endpoint + real MQTT socket :: failure=webhook timeout not fail-closed
case 16: test=reorder_swaps_evaluation_order_and_rejects_bad_without_change at crates/broker-auth/src/authz_sources.rs:987 :: production=authz sources :: failure=authz evaluation order bug
case 17: test=registry_enable_drives_publish_verdict_through_memory_auth at crates/broker-auth/src/authz_sources.rs:1161 + authz_no_match_deny_ignore_drops_without_disconnect at crates/broker-node/src/tests/authz.rs:879 :: production=authz sources + memory auth :: failure=undecided policy not applied
case 18: test=webhook_will_consults_verdict_through_broker at crates/broker-node/src/tests/authn_webhook.rs:548 :: production=webhook + real MQTT socket :: failure=will path broker bug
case 19: test=webhook_will_consults_verdict_through_broker at crates/broker-node/src/tests/authn_webhook.rs:548 :: production=webhook + real MQTT socket :: failure=will path broker bug
case 20: no test :: N/A :: N/A - IndraMQTT does not forbid client PUBLISH to $ topics; TopicFilter::matches in crates/broker-protocol/src/lib.rs:123-132 guards wildcard matching per MQTT 5.0 sec 4.7.2

SLOP: none

CLASSES: none
