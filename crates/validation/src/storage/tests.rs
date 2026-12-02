use super::*;

#[test]
fn fixture_checksums_match_published_crc32c_vector() {
    assert_eq!(crc32c(b"123456789"), 0xe306_9283);
}
