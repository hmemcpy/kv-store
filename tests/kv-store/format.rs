use super::*;

#[test]
fn crc32c_standard_vector() {
    assert_eq!(crc(&[b"123", b"456789"]), 0xe3069283);
}

#[test]
fn short_payload_requires_intact_header() -> Result<(), Box<dyn std::error::Error>> {
    let mut encoded = Vec::new();
    write_record(
        &mut encoded,
        TenantId(7),
        &Key::new(vec![0, 1])?,
        &Value::new(vec![13, 10, 0])?,
    )?;
    let size = encoded.len() as u64 - 1;
    assert!(matches!(
        read_record(&mut &encoded[..], size, MAX_VALUE)?,
        Record::ShortTail
    ));
    encoded[8] ^= 1;
    assert!(read_record(&mut &encoded[..], size, MAX_VALUE).is_err());
    Ok(())
}

#[test]
fn v1_segment_and_record_layout() -> Result<(), Box<dyn std::error::Error>> {
    let key = Key::new(b"k".to_vec())?;
    let value = Value::new(b"value".to_vec())?;
    let id = SegmentId(11);
    let mut encoded = Vec::new();
    write_segment_header(&mut encoded, id)?;
    write_record(&mut encoded, TenantId(7), &key, &value)?;
    assert_eq!(u32_at(&encoded, 8)?, 1);
    assert_eq!(u32_at(&encoded, SEGMENT_HEADER + 8)?, 1);
    assert_eq!(u32_at(&encoded, SEGMENT_HEADER + 12)?, 5);
    assert_eq!(RECORD_OVERHEAD, 24);
    assert_eq!(encoded.len(), SEGMENT_HEADER + RECORD_OVERHEAD + 6);

    let mut input = encoded.as_slice();
    read_segment_header(&mut input, id)?;
    let Record::Verified(record) = read_record(&mut input, (RECORD_OVERHEAD + 6) as u64, 6)? else {
        return Err(invalid("encoded record did not replay").into());
    };
    assert_eq!(record.encoded_len(), RECORD_OVERHEAD + 6);
    let (tenant, actual_key, actual_value) = record.into_parts();
    assert_eq!(tenant, TenantId(7));
    assert_eq!(actual_key.as_bytes(), key.as_bytes());
    assert_eq!(actual_value.as_bytes(), value.as_bytes());
    assert!(input.is_empty());
    Ok(())
}

#[test]
fn unsupported_segment_versions_are_rejected() -> io::Result<()> {
    let id = SegmentId(11);
    for version in [0u32, 2, 3, 4, u32::MAX] {
        let mut encoded = Vec::new();
        write_segment_header(&mut encoded, id)?;
        encoded[8..12].copy_from_slice(&version.to_le_bytes());
        let checksum = crc(&[&encoded[..20]]).to_le_bytes();
        encoded[20..].copy_from_slice(&checksum);
        let Err(error) = read_segment_header(&mut encoded.as_slice(), id) else {
            return Err(invalid("unsupported segment version was accepted"));
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "unsupported segment version");
    }
    Ok(())
}
