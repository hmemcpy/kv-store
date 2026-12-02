use super::*;

#[test]
fn line_frames_keep_empty_tokens_and_every_binary_byte() {
    let wire = Wire::HexLines;
    assert_eq!(wire.encode(&Command::Get(Vec::new())), b"GET \n");
    assert_eq!(
        wire.encode(&Command::Set(Vec::new(), Vec::new())),
        b"SET  \n"
    );
    assert_eq!(
        wire.encode(&Command::Set(vec![0, 255], b"a\r\nb".to_vec())),
        b"SET 00ff 610d0a62\n"
    );
}
