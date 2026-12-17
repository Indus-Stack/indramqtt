//! Encoding, numeric conversion, and compression built-in functions for the rule standard library.

use std::io::{Read, Write};

use serde_json::Value;

use crate::stdlib::{
    b64_of, bytes_arg, capped_string, hex_val, to_s, zlib_decode_input, MAX_STDLIB_STRING_BYTES,
};

/// Maximum option arguments for base64 encode/decode.
/// Reason: functions accept at most two flags, so 16 bounds attacker lists.
const MAX_B64_OPTION_ARGS: usize = 16;

/// Compressed LZ4 input size multiplier.
/// Reason: base64 wire form (~4/3) plus LZ4 frame overhead exceeds 1 MiB; 4x bounds input before decompression.
const MAX_LZ4_INPUT_MULTIPLIER: usize = 4;

/// LZ4 Frame Format spec: four-byte frame magic number.
const LZ4_FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4d, 0x18];

/// LZ4 Frame Format spec: FLG bits 7..6 hold the version field.
const LZ4_FLG_VERSION_MASK: u8 = 0xC0;

/// LZ4 Frame Format spec: FLG version bits equal `0b01` (`0x40`).
const LZ4_FLG_VERSION_BITS: u8 = 0x40;

/// LZ4 Frame Format spec: FLG bit 1 marks the reserved bit (equals zero).
const LZ4_FLG_RESERVED_MASK: u8 = 0x02;

/// LZ4 Frame Format spec: FLG bit 4 enables a four-byte checksum after each block.
const LZ4_FLG_BLOCK_CHECKSUM: u8 = 0x10;

/// LZ4 Frame Format spec: FLG bit 3 enables an eight-byte header content size field.
const LZ4_FLG_CONTENT_SIZE: u8 = 0x08;

/// LZ4 Frame Format spec: FLG bit 2 enables a four-byte trailing content checksum.
const LZ4_FLG_CONTENT_CHECKSUM: u8 = 0x04;

/// LZ4 Frame Format spec: FLG bit 0 enables a four-byte header dictionary ID field.
const LZ4_FLG_DICT_ID: u8 = 0x01;

/// LZ4 Frame Format spec: minimum header length (4 magic + 2 descriptor + 1 checksum bytes).
const LZ4_MIN_HEADER_LEN: usize = 7;

/// LZ4 Frame Format spec: byte length of the optional header content size field.
const LZ4_CONTENT_SIZE_LEN: usize = 8;

/// LZ4 Frame Format spec: byte length of the optional header dictionary ID field.
const LZ4_DICT_ID_LEN: usize = 4;

/// LZ4 Frame Format spec: byte length of block headers, EndMark, and checksum fields.
const LZ4_FIELD_LEN: usize = 4;

/// LZ4 Frame Format spec: 31-bit mask for the block payload length field.
const LZ4_BLOCK_LEN_MASK: u32 = 0x7FFF_FFFF;

/// Decode an ASCII hex string, zero-left-padding odd-length digit strings.
pub(crate) fn hex_decode(s: &str) -> Option<Vec<u8>> {
    let b = s.as_bytes();
    if b.len() > MAX_STDLIB_STRING_BYTES.saturating_mul(2) {
        return None;
    }
    let mut out = Vec::with_capacity(b.len().div_ceil(2));
    let mut i = 0;
    if b.len() % 2 == 1 {
        let lo = hex_val(b[0])?;
        out.push(lo);
        i = 1;
    }
    while i < b.len() {
        let (Some(hi), Some(lo)) = (hex_val(b[i]), hex_val(b[i + 1])) else {
            return None;
        };
        out.push((hi << 4) | lo);
        i += 2;
    }
    Some(out)
}

/// Decode a hexadecimal string (with optional prefix) into a UTF-8 string.
pub(crate) fn func_hexstr2bin(args: &[Value]) -> Value {
    if args.len() != 1 && args.len() != 2 {
        return Value::Null;
    }
    let Some(raw) = args[0].as_str() else {
        return Value::Null;
    };
    let mut s = raw;
    if args.len() == 2 {
        let Some(prefix) = args[1].as_str() else {
            return Value::Null;
        };
        let Some(rest) = s.strip_prefix(prefix) else {
            return Value::Null;
        };
        s = rest;
    }
    let Some(bytes) = hex_decode(s.trim()) else {
        return Value::Null;
    };
    match String::from_utf8(bytes) {
        Ok(text) => capped_string(text),
        Err(_) => Value::Null,
    }
}

fn f64_to_i64(f: f64) -> Option<i64> {
    if !f.is_finite() {
        return None;
    }
    let t = f.trunc();
    // `i64::MAX as f64` rounds up to 2^63, which is outside `i64` range.
    if t >= (i64::MIN as f64) && t < 9_223_372_036_854_775_808.0 {
        Some(t as i64)
    } else {
        None
    }
}

/// Convert an integer, float, boolean, or numeric string (including float strings) to `i64`.
pub(crate) fn func_int(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    match &args[0] {
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::from(i)
            } else if let Some(u) = n.as_u64() {
                i64::try_from(u).map(Value::from).unwrap_or(Value::Null)
            } else if let Some(f) = n.as_f64() {
                f64_to_i64(f).map(Value::from).unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        }
        Value::String(s) => {
            let t = s.trim();
            if let Ok(i) = t.parse::<i64>() {
                Value::from(i)
            } else if let Ok(f) = t.parse::<f64>() {
                f64_to_i64(f).map(Value::from).unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        }
        Value::Bool(b) => Value::from(i64::from(*b)),
        _ => Value::Null,
    }
}

/// Parse base64 options (`urlsafe`, `no_padding`), ignoring unknown string options.
pub(crate) fn b64_options(args: &[Value], from: usize) -> Option<base64::engine::GeneralPurpose> {
    use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
    let mut urlsafe = false;
    let mut no_pad = false;
    for arg in args.iter().skip(from) {
        let opt = arg.as_str().map(|s| s.trim().to_ascii_lowercase())?;
        match opt.as_str() {
            "urlsafe" => urlsafe = true,
            "no_padding" => no_pad = true,
            _ => {}
        }
    }
    Some(match (urlsafe, no_pad) {
        (false, false) => STANDARD,
        (false, true) => STANDARD_NO_PAD,
        (true, false) => URL_SAFE,
        (true, true) => URL_SAFE_NO_PAD,
    })
}

/// Encode input to base64 with up to 16 option arguments.
pub(crate) fn func_base64_encode_full(args: &[Value]) -> Value {
    if args.is_empty() || args.len() > 1 + MAX_B64_OPTION_ARGS {
        return Value::Null;
    }
    if args[0].is_null() {
        return Value::Null;
    }
    let engine = if args.len() == 1 {
        use base64::engine::general_purpose::STANDARD;
        STANDARD
    } else {
        let Some(e) = b64_options(args, 1) else {
            return Value::Null;
        };
        e
    };
    use base64::Engine as _;
    capped_string(engine.encode(to_s(&args[0]).as_bytes()))
}

/// Decode base64 text with up to 16 option arguments.
pub(crate) fn func_base64_decode_full(args: &[Value]) -> Value {
    if args.is_empty() || args.len() > 1 + MAX_B64_OPTION_ARGS {
        return Value::Null;
    }
    let Some(text) = args[0].as_str().map(str::to_string) else {
        return Value::Null;
    };
    let engine = if args.len() == 1 {
        use base64::engine::general_purpose::STANDARD;
        STANDARD
    } else {
        let Some(e) = b64_options(args, 1) else {
            return Value::Null;
        };
        e
    };
    use base64::Engine as _;
    match engine.decode(text.trim()) {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(s) => capped_string(s),
            Err(_) => Value::Null,
        },
        Err(_) => Value::Null,
    }
}

/// Compress input bytes with zlib and return base64 text.
pub(crate) fn func_zip(args: &[Value]) -> Value {
    if args.len() != 1 {
        return Value::Null;
    }
    if let Some(Value::String(s)) = args.first() {
        if s.len() > MAX_STDLIB_STRING_BYTES {
            return Value::Null;
        }
    }
    let Some(raw) = bytes_arg(args, 0) else {
        return Value::Null;
    };
    if raw.len() > MAX_STDLIB_STRING_BYTES {
        return Value::Null;
    }
    let mut enc = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    if enc.write_all(&raw).is_err() {
        return Value::Null;
    }
    match enc.finish() {
        Ok(out) => b64_of(&out),
        Err(_) => Value::Null,
    }
}

/// Verify LZ4 frame block lengths, EndMark, and optional content checksum length.
fn has_valid_lz4_frame_boundaries(data: &[u8]) -> bool {
    if data.len() < LZ4_MIN_HEADER_LEN || data[0..LZ4_FIELD_LEN] != LZ4_FRAME_MAGIC {
        return false;
    }
    let flg = data[LZ4_FIELD_LEN];
    if (flg & LZ4_FLG_VERSION_MASK) != LZ4_FLG_VERSION_BITS || (flg & LZ4_FLG_RESERVED_MASK) != 0 {
        return false;
    }
    let has_block_checksum = (flg & LZ4_FLG_BLOCK_CHECKSUM) != 0;
    let has_content_size = (flg & LZ4_FLG_CONTENT_SIZE) != 0;
    let has_content_checksum = (flg & LZ4_FLG_CONTENT_CHECKSUM) != 0;
    let has_dict_id = (flg & LZ4_FLG_DICT_ID) != 0;

    let header_len = LZ4_MIN_HEADER_LEN
        + if has_content_size {
            LZ4_CONTENT_SIZE_LEN
        } else {
            0
        }
        + if has_dict_id { LZ4_DICT_ID_LEN } else { 0 };
    if data.len() < header_len {
        return false;
    }

    let mut pos = header_len;
    loop {
        let Some(header_end) = pos.checked_add(LZ4_FIELD_LEN) else {
            return false;
        };
        if header_end > data.len() {
            return false;
        }
        let Ok(len_bytes) = <[u8; LZ4_FIELD_LEN]>::try_from(&data[pos..header_end]) else {
            return false;
        };
        let raw_len = u32::from_le_bytes(len_bytes);
        pos = header_end;
        if raw_len == 0 {
            let expected_trailer = if has_content_checksum {
                LZ4_FIELD_LEN
            } else {
                0
            };
            return data.len() - pos == expected_trailer;
        }
        let block_bytes = (raw_len & LZ4_BLOCK_LEN_MASK) as usize;
        let checksum_bytes = if has_block_checksum { LZ4_FIELD_LEN } else { 0 };
        let Some(next_pos) = pos
            .checked_add(block_bytes)
            .and_then(|p| p.checked_add(checksum_bytes))
        else {
            return false;
        };
        if next_pos > data.len() {
            return false;
        }
        pos = next_pos;
    }
}

/// Decompress an LZ4 frame and verify block boundaries, EndMark, and content checksum.
pub(crate) fn func_lz4_uncompress(args: &[Value]) -> Value {
    let Some(data) = zlib_decode_input(args) else {
        return Value::Null;
    };
    if data.is_empty()
        || data.len() > MAX_STDLIB_STRING_BYTES.saturating_mul(MAX_LZ4_INPUT_MULTIPLIER)
    {
        return Value::Null;
    }
    if !has_valid_lz4_frame_boundaries(&data) {
        return Value::Null;
    }
    let dec = lz4_flex::frame::FrameDecoder::new(data.as_slice());
    let mut out = Vec::new();
    let mut limited = dec.take((MAX_STDLIB_STRING_BYTES + 1) as u64);
    if limited.read_to_end(&mut out).is_err() {
        return Value::Null;
    }
    if out.len() > MAX_STDLIB_STRING_BYTES {
        return Value::Null;
    }
    match String::from_utf8(out) {
        Ok(s) => capped_string(s),
        Err(_) => Value::Null,
    }
}
