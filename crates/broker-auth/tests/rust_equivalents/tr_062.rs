//! Integration tests for TR-062 behaviours in `broker-auth`.

use broker_auth::PskStore;
use std::io::Write;
use tempfile::NamedTempFile;

#[test]
fn tr_062_psk_load_file_trims_lf_and_crlf() {
    let mut file = NamedTempFile::new().expect("temp PSK file creates");
    let content = concat!(
        "id-bare:11111111111111111111111111111111\n",
        "id-lf:22222222222222222222222222222222\n",
        "id-crlf:33333333333333333333333333333333\r\n",
        "id-last:44444444444444444444444444444444"
    );
    file.write_all(content.as_bytes())
        .expect("temp PSK file writes");
    file.flush().expect("temp PSK file flushes");

    let path = file.path().to_str().expect("temp path is valid UTF-8");
    let store = PskStore::new();
    let count = store.load_file(path).expect("PSK file loads");

    assert_eq!(count, 4);
    assert_eq!(store.len(), 4);
    assert_eq!(store.lookup(b"id-bare"), Some(vec![0x11u8; 16]));
    assert_eq!(store.lookup(b"id-lf"), Some(vec![0x22u8; 16]));
    assert_eq!(store.lookup(b"id-crlf"), Some(vec![0x33u8; 16]));
    assert_eq!(store.lookup(b"id-last"), Some(vec![0x44u8; 16]));
}
