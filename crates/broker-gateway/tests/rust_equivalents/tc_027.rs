use broker_gateway::lwm2m::{Lwm2mError, TlvRecord, TlvType};

/// Decode and encode 24-bit length TLV records and reject truncated 24-bit frames.
#[test]
fn tc_027_tlv_24bit_length_encode_decode() {
    // Header 0xD8: ResourceWithValue (0b11), 8-bit ID (0), 24-bit length (0b11).
    let raw_24bit = [0xD8u8, 0x01, 0x00, 0x00, 0x01, 0x00];
    let parsed = TlvRecord::decode_all(&raw_24bit).expect("decode 24-bit length record");
    assert_eq!(
        parsed,
        vec![TlvRecord {
            tlv_type: TlvType::ResourceWithValue as u8,
            identifier: 1,
            value: vec![0x00],
            children: Vec::new(),
        }]
    );

    // Payload of 65,536 bytes requires a 24-bit length field on encode.
    let large_payload = vec![0xAAu8; 65_536];
    let large_rec = TlvRecord::resource_value(8, large_payload);
    let encoded = large_rec.encode();
    assert_eq!(encoded.len(), 5 + 65_536);
    assert_eq!(&encoded[..5], [0xD8, 0x08, 0x01, 0x00, 0x00]);

    let roundtrip = TlvRecord::decode_all(&encoded).expect("decode large 24-bit TLV");
    assert_eq!(roundtrip, vec![large_rec]);

    // Reject truncated 24-bit length field and truncated value payload.
    let short_len = [0xD8u8, 0x01, 0x00, 0x01];
    assert_eq!(
        TlvRecord::decode_all(&short_len),
        Err(Lwm2mError::InvalidLengthField)
    );

    let short_val = [0xD8u8, 0x01, 0x00, 0x00, 0x02, 0x00];
    assert_eq!(
        TlvRecord::decode_all(&short_val),
        Err(Lwm2mError::BufferTooShort)
    );
}
