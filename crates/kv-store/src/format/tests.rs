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
        RecordFormat::V1,
        TenantId(7),
        &Key::new(vec![0, 1])?,
        &Value::new(vec![13, 10, 0])?,
    )?;
    let size = encoded.len() as u64 - 1;
    assert!(matches!(
        read_record(&mut &encoded[..], RecordFormat::V1, size, MAX_VALUE)?,
        Record::ShortTail
    ));
    encoded[8] ^= 1;
    assert!(read_record(&mut &encoded[..], RecordFormat::V1, size, MAX_VALUE).is_err());
    Ok(())
}

#[test]
fn segment_version_selects_actual_record_layout() -> Result<(), Box<dyn std::error::Error>> {
    let key = Key::new(b"k".to_vec())?;
    let value = Value::new(b"value".to_vec())?;
    for (format, version, overhead, first_length) in [
        (RecordFormat::V1, 1, 24, 1),
        (RecordFormat::V2, 2, 24, 5),
        (RecordFormat::TrailingChecksum, 3, 20, 1),
        (RecordFormat::LengthOnly, 4, 16, 1),
    ] {
        let id = SegmentId(11);
        let mut encoded = Vec::new();
        write_segment_header(&mut encoded, id, format)?;
        write_record(&mut encoded, format, TenantId(7), &key, &value)?;
        assert_eq!(u32_at(&encoded, 8)?, version);
        assert_eq!(u32_at(&encoded, SEGMENT_HEADER + 8)?, first_length);
        assert_eq!(encoded.len(), SEGMENT_HEADER + overhead + 6);

        let mut input = encoded.as_slice();
        let decoded = read_segment_header(&mut input, id)?;
        assert_eq!(decoded, format);
        let Record::Verified(record) = read_record(&mut input, decoded, (overhead + 6) as u64, 6)?
        else {
            return Err(invalid("encoded record did not replay").into());
        };
        assert_eq!(record.encoded_len(), overhead + 6);
        let (tenant, actual_key, actual_value) = record.into_parts();
        assert_eq!(tenant, TenantId(7));
        assert_eq!(actual_key.as_bytes(), key.as_bytes());
        assert_eq!(actual_value.as_bytes(), value.as_bytes());
        assert!(input.is_empty());
    }
    Ok(())
}
