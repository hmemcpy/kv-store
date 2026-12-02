use crate::{Key, MAX_KEY, MAX_VALUE, TenantId, Value};
use std::{
    collections::HashSet,
    io::{self, Read, Write},
};

const MANIFEST_VERSION: u32 = 1;
const SEGMENT_MAGIC: &[u8; 8] = b"KVSTOREA";
const MANIFEST_MAGIC: &[u8; 8] = b"KVSTOREM";
pub(crate) const SEGMENT_HEADER: usize = 24;
const LENGTH_HEADER: usize = 16;
const CHECKSUM: usize = 4;
const MAX_RECORD_HEADER: usize = LENGTH_HEADER + CHECKSUM;
const MANIFEST_BASE: usize = 44;
const MAX_SEALED: usize = 1 << 20;
pub(crate) const MAX_MANIFEST: usize = MANIFEST_BASE + MAX_SEALED * 16;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum RecordFormat {
    #[default]
    V1,
    V2,
    TrailingChecksum,
    LengthOnly,
}

impl RecordFormat {
    fn version(self) -> u32 {
        match self {
            Self::V1 => 1,
            Self::V2 => 2,
            Self::TrailingChecksum => 3,
            Self::LengthOnly => 4,
        }
    }

    fn from_version(version: u32) -> io::Result<Self> {
        match version {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            3 => Ok(Self::TrailingChecksum),
            4 => Ok(Self::LengthOnly),
            _ => Err(invalid("unsupported segment version")),
        }
    }

    const fn header_checksum(self) -> bool {
        matches!(self, Self::V1 | Self::V2)
    }

    const fn trailing_checksum(self) -> bool {
        !matches!(self, Self::LengthOnly)
    }

    const fn header_len(self) -> usize {
        LENGTH_HEADER + if self.header_checksum() { CHECKSUM } else { 0 }
    }

    pub(crate) const fn overhead(self) -> usize {
        self.header_len()
            + if self.trailing_checksum() {
                CHECKSUM
            } else {
                0
            }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SegmentId(pub(crate) u64);

#[derive(Debug, Clone, Copy)]
pub(crate) struct Generation(pub(crate) u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Sealed {
    pub(crate) id: SegmentId,
    pub(crate) len: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct Manifest {
    pub(crate) generation: Generation,
    pub(crate) high_water: SegmentId,
    pub(crate) active: SegmentId,
    pub(crate) sealed: Vec<Sealed>,
}

// The decoder checks lengths and all checksums defined by the file's format.
// Neither an admitted SET nor an incomplete tail is a decoded record.
pub(crate) struct VerifiedRecord(TenantId, Key, Value, usize);

impl VerifiedRecord {
    pub(crate) fn into_parts(self) -> (TenantId, Key, Value) {
        (self.0, self.1, self.2)
    }
    pub(crate) fn encoded_len(&self) -> usize {
        self.3
    }
}

pub(crate) enum Record {
    Verified(VerifiedRecord),
    ShortTail,
}

const fn crc_table() -> [u32; 256] {
    let mut table = [0; 256];
    let mut i = 0;
    while i < table.len() {
        let mut val = i as u32;
        let mut bit = 0;
        while bit < 8 {
            val = (val >> 1) ^ (0x82f63b78 & 0u32.wrapping_sub(val & 1));
            bit += 1;
        }
        table[i] = val;
        i += 1;
    }
    table
}
const CRC_TABLE: [u32; 256] = crc_table();

fn crc(parts: &[&[u8]]) -> u32 {
    let mut state = !0u32;
    for part in parts {
        for &byte in *part {
            state = CRC_TABLE[usize::from((state as u8) ^ byte)] ^ (state >> 8);
        }
    }
    !state
}

pub(crate) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
pub(crate) fn exhausted(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::OutOfMemory, message)
}

fn field<const N: usize>(bytes: &[u8], offset: usize) -> io::Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| invalid("short field"))
}
fn u32_at(bytes: &[u8], offset: usize) -> io::Result<u32> {
    Ok(u32::from_le_bytes(field(bytes, offset)?))
}
fn u64_at(bytes: &[u8], offset: usize) -> io::Result<u64> {
    Ok(u64::from_le_bytes(field(bytes, offset)?))
}

pub(crate) fn manifest_bytes(m: &Manifest) -> io::Result<Vec<u8>> {
    if m.sealed.len() > MAX_SEALED {
        return Err(invalid("too many sealed segments"));
    }
    let count = u32::try_from(m.sealed.len()).map_err(io::Error::other)?;
    let mut out = Vec::with_capacity(MANIFEST_BASE + m.sealed.len() * 16);
    out.extend(MANIFEST_MAGIC);
    out.extend(MANIFEST_VERSION.to_le_bytes());
    out.extend(m.generation.0.to_le_bytes());
    out.extend(m.high_water.0.to_le_bytes());
    out.extend(m.active.0.to_le_bytes());
    out.extend(count.to_le_bytes());
    for sealed in &m.sealed {
        out.extend(sealed.id.0.to_le_bytes());
        out.extend(sealed.len.to_le_bytes());
    }
    out.extend(crc(&[&out]).to_le_bytes());
    Ok(out)
}

pub(crate) fn parse_manifest(bytes: &[u8]) -> io::Result<Manifest> {
    if bytes.len() < MANIFEST_BASE || bytes.get(..8) != Some(MANIFEST_MAGIC) {
        return Err(invalid("bad manifest header"));
    }
    let (content, checksum) = bytes.split_at(bytes.len() - 4);
    if crc(&[content]) != u32_at(checksum, 0)? {
        return Err(invalid("bad manifest checksum"));
    }
    if u32_at(bytes, 8)? != MANIFEST_VERSION {
        return Err(invalid("unsupported manifest version"));
    }
    let generation = Generation(u64_at(bytes, 12)?);
    let high_water = SegmentId(u64_at(bytes, 20)?);
    let active = SegmentId(u64_at(bytes, 28)?);
    let count = usize::try_from(u32_at(bytes, 36)?).map_err(io::Error::other)?;
    if generation.0 == 0
        || active.0 == 0
        || active > high_water
        || count > MAX_SEALED
        || bytes.len() != MANIFEST_BASE + count * 16
    {
        return Err(invalid("bad manifest fields"));
    }
    let mut sealed = Vec::with_capacity(count);
    let mut used = HashSet::with_capacity(count + 1);
    used.insert(active);
    for i in 0..count {
        let offset = 40 + i * 16;
        let id = SegmentId(u64_at(bytes, offset)?);
        let len = u64_at(bytes, offset + 8)?;
        if id.0 == 0 || id > high_water || len < SEGMENT_HEADER as u64 || !used.insert(id) {
            return Err(invalid("bad sealed segment reference"));
        }
        sealed.push(Sealed { id, len });
    }
    Ok(Manifest {
        generation,
        high_water,
        active,
        sealed,
    })
}

pub(crate) fn write_segment_header(
    out: &mut impl Write,
    id: SegmentId,
    format: RecordFormat,
) -> io::Result<()> {
    let mut header = [0; SEGMENT_HEADER];
    let whole = [
        SEGMENT_MAGIC.as_slice(),
        &format.version().to_le_bytes(),
        &id.0.to_le_bytes(),
    ];
    let mut cursor = header.as_mut_slice();
    for field in whole {
        cursor.write_all(field)?;
    }
    let crc = crc(&[&header[..20]]).to_le_bytes();
    header[20..].copy_from_slice(&crc);
    out.write_all(&header)
}

pub(crate) fn read_segment_header(
    input: &mut impl Read,
    id: SegmentId,
) -> io::Result<RecordFormat> {
    let mut header = [0; SEGMENT_HEADER];
    input.read_exact(&mut header)?;
    if header.get(..8) != Some(SEGMENT_MAGIC) || crc(&[&header[..20]]) != u32_at(&header, 20)? {
        return Err(invalid("bad segment header or checksum"));
    }
    let format = RecordFormat::from_version(u32_at(&header, 8)?)?;
    if u64_at(&header, 12)? != id.0 {
        return Err(invalid("segment identity mismatch"));
    }
    Ok(format)
}

pub(crate) fn record_len(format: RecordFormat, key: &Key, value: &Value) -> usize {
    format.overhead() + key.as_bytes().len() + value.as_bytes().len()
}

pub(crate) fn write_record(
    out: &mut impl Write,
    format: RecordFormat,
    tenant: TenantId,
    key: &Key,
    value: &Value,
) -> io::Result<()> {
    let key = key.as_bytes();
    let value = value.as_bytes();
    let tenant = tenant.0.to_le_bytes();
    let key_len = u32::try_from(key.len())
        .map_err(io::Error::other)?
        .to_le_bytes();
    let value_len = u32::try_from(value.len())
        .map_err(io::Error::other)?
        .to_le_bytes();
    // V2 deliberately changes the wire layout while retaining the same
    // checksum guarantees and byte count. It cannot use the V1 decoder.
    let (first, second) = if format == RecordFormat::V2 {
        (value_len, key_len)
    } else {
        (key_len, value_len)
    };
    let mut header = [0; MAX_RECORD_HEADER];
    let mut cursor = header.as_mut_slice();
    for field in [tenant.as_slice(), &first, &second] {
        cursor.write_all(field)?;
    }
    if format.header_checksum() {
        let checksum = crc(&[&header[..LENGTH_HEADER]]).to_le_bytes();
        header[LENGTH_HEADER..].copy_from_slice(&checksum);
    }
    let header = &header[..format.header_len()];
    for part in [header, key, value] {
        out.write_all(part)?;
    }
    if format.trailing_checksum() {
        out.write_all(&crc(&[header, key, value]).to_le_bytes())?;
    }
    Ok(())
}

pub(crate) fn byte_buffer(len: usize) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    out.try_reserve_exact(len).map_err(io::Error::other)?;
    out.resize(len, 0);
    Ok(out)
}

pub(crate) fn read_record(
    input: &mut impl Read,
    format: RecordFormat,
    remaining: u64,
    scratch_budget: usize,
) -> io::Result<Record> {
    if remaining < format.header_len() as u64 {
        return Ok(Record::ShortTail);
    }
    let mut buffer = [0; MAX_RECORD_HEADER];
    let header = &mut buffer[..format.header_len()];
    input.read_exact(header)?;
    if format.header_checksum()
        && crc(&[&header[..LENGTH_HEADER]]) != u32_at(header, LENGTH_HEADER)?
    {
        return Err(invalid("bad record header checksum"));
    }
    let tenant = TenantId(u64_at(header, 0)?);
    let (key_offset, value_offset) = if format == RecordFormat::V2 {
        (12, 8)
    } else {
        (8, 12)
    };
    let kl = usize::try_from(u32_at(header, key_offset)?).map_err(io::Error::other)?;
    let vl = usize::try_from(u32_at(header, value_offset)?).map_err(io::Error::other)?;
    if kl > MAX_KEY || vl > MAX_VALUE {
        return Err(invalid("record lengths exceed format limits"));
    }
    let encoded = format.overhead() + kl + vl;
    if remaining < encoded as u64 {
        return Ok(Record::ShortTail);
    }
    if kl + vl > scratch_budget {
        return Err(exhausted("compaction record scratch exceeds budget"));
    }
    let mut key = byte_buffer(kl)?;
    let mut value = byte_buffer(vl)?;
    input.read_exact(&mut key)?;
    input.read_exact(&mut value)?;
    if format.trailing_checksum() {
        let mut checksum = [0; CHECKSUM];
        input.read_exact(&mut checksum)?;
        if crc(&[header, &key, &value]) != u32::from_le_bytes(checksum) {
            return Err(invalid("bad record checksum"));
        }
    }
    Ok(Record::Verified(VerifiedRecord(
        tenant,
        Key::new(key).map_err(io::Error::other)?,
        Value::new(value).map_err(io::Error::other)?,
        encoded,
    )))
}

#[cfg(test)]
mod tests {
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
            let Record::Verified(record) =
                read_record(&mut input, decoded, (overhead + 6) as u64, 6)?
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
}
