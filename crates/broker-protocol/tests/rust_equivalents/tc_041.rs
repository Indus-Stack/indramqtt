use broker_protocol::wire::{self, MAX_REMAINING};
use broker_protocol::QoS;

/// Variable byte integers in `0..=MAX_REMAINING` encode and decode without loss.
#[test]
fn tc_041_varint_round_trip_and_range() {
    let cases: &[u32] = &[
        0,
        1,
        127,
        128,
        16_383,
        16_384,
        2_097_151,
        2_097_152,
        MAX_REMAINING as u32,
    ];
    for &value in cases {
        let mut out = Vec::new();
        wire::encode_varint(value, &mut out);
        match wire::decode_varint(&out) {
            Ok(Some((decoded, n))) => {
                assert_eq!(
                    decoded, value,
                    "varint round-trip value mismatch for {value}"
                );
                assert_eq!(
                    n,
                    out.len(),
                    "varint consumed byte count mismatch for {value}"
                );
            }
            Ok(None) => panic!("decode_varint returned None for value {value}"),
            Err(_) => panic!("decode_varint errored for value {value}"),
        }
    }
    assert!(
        wire::decode_varint(&[0x80, 0x80, 0x80, 0x80, 0x01]).is_err(),
        "5-byte varint above MAX_REMAINING must be rejected"
    );
}

/// Protocol level 3 forces CONNACK flags to `0x00`, level 4 preserves `session_present`,
/// and level 5 encodes an MQTT 5 CONNACK with a properties length varint.
#[test]
fn tc_041_connack_protocol_level_flags() {
    let mut out = Vec::new();
    wire::encode_connack(true, 0, 3, &mut out);
    assert_eq!(
        out,
        &[0x20, 0x02, 0x00, 0x00],
        "level 3 must force flags 0x00"
    );

    let mut out = Vec::new();
    wire::encode_connack(true, 0, 4, &mut out);
    assert_eq!(
        out,
        &[0x20, 0x02, 0x01, 0x00],
        "level 4 uses session_present flag"
    );

    let mut out = Vec::new();
    wire::encode_connack_v5(false, 0, &Default::default(), &mut out);
    assert_eq!(out.len(), 5, "v5 CONNACK byte count");
    assert_eq!(out[0], 0x20, "v5 CONNACK packet type");
    assert_eq!(out[1], 0x03, "v5 CONNACK remaining length");
    assert_eq!(out[2], 0x00, "v5 CONNACK session present");
    assert_eq!(out[3], 0x00, "v5 CONNACK reason code");
    assert_eq!(out[4], 0x00, "v5 CONNACK properties length varint");
}

/// `QoS` derives `Ord`, and `std::cmp::min` returns the lower QoS level.
#[test]
fn tc_041_qos_min_both_equal_returns_either() {
    let a = QoS::AtLeastOnce;
    let b = QoS::AtLeastOnce;
    assert_eq!(std::cmp::min(a, b), QoS::AtLeastOnce);
}

#[test]
fn tc_041_qos_min_first_smaller_returns_first() {
    assert_eq!(
        std::cmp::min(QoS::AtMostOnce, QoS::AtLeastOnce),
        QoS::AtMostOnce
    );
    assert_eq!(
        std::cmp::min(QoS::AtMostOnce, QoS::ExactlyOnce),
        QoS::AtMostOnce
    );
}

#[test]
fn tc_041_qos_min_first_smaller_returns_first_qos1_vs_qos2() {
    assert_eq!(
        std::cmp::min(QoS::AtLeastOnce, QoS::ExactlyOnce),
        QoS::AtLeastOnce
    );
}

#[test]
fn tc_041_qos_min_second_smaller_returns_second() {
    assert_eq!(
        std::cmp::min(QoS::AtLeastOnce, QoS::AtMostOnce),
        QoS::AtMostOnce
    );
    assert_eq!(
        std::cmp::min(QoS::ExactlyOnce, QoS::AtMostOnce),
        QoS::AtMostOnce
    );
}

#[test]
fn tc_041_qos_min_second_smaller_returns_second_qos2_vs_qos1() {
    assert_eq!(
        std::cmp::min(QoS::ExactlyOnce, QoS::AtLeastOnce),
        QoS::AtLeastOnce
    );
}

/// `QoS::try_from` maps `u8` values to `QoS` variants, and `u8::from` maps back.
#[test]
fn tc_041_qos_value_of() {
    match QoS::try_from(0u8) {
        Ok(q) => assert_eq!(q, QoS::AtMostOnce),
        Err(_) => panic!("QoS::try_from(0) should succeed"),
    }
    match QoS::try_from(1u8) {
        Ok(q) => assert_eq!(q, QoS::AtLeastOnce),
        Err(_) => panic!("QoS::try_from(1) should succeed"),
    }
    match QoS::try_from(2u8) {
        Ok(q) => assert_eq!(q, QoS::ExactlyOnce),
        Err(_) => panic!("QoS::try_from(2) should succeed"),
    }
    if QoS::try_from(3u8).is_ok() {
        panic!("QoS::try_from(3) should fail")
    }
    assert_eq!(u8::from(QoS::AtMostOnce), 0u8);
    assert_eq!(u8::from(QoS::AtLeastOnce), 1u8);
    assert_eq!(u8::from(QoS::ExactlyOnce), 2u8);
}
