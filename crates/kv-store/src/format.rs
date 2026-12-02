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
const RECORD_HEADER: usize = LENGTH_HEADER + CHECKSUM;
pub(crate) const RECORD_OVERHEAD: usize = 24;
const MANIFEST_BASE: usize = 44;
const MAX_SEALED: usize = 1 << 20;
pub(crate) const MAX_MANIFEST: usize = MANIFEST_BASE + MAX_SEALED * 16;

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

pub(crate) fn write_segment_header(out: &mut impl Write, id: SegmentId) -> io::Result<()> {
    let mut header = [0; SEGMENT_HEADER];
    let whole = [
        SEGMENT_MAGIC.as_slice(),
        &1u32.to_le_bytes(),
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

pub(crate) fn read_segment_header(input: &mut impl Read, id: SegmentId) -> io::Result<()> {
    let mut header = [0; SEGMENT_HEADER];
    input.read_exact(&mut header)?;
    if header.get(..8) != Some(SEGMENT_MAGIC) || crc(&[&header[..20]]) != u32_at(&header, 20)? {
        return Err(invalid("bad segment header or checksum"));
    }
    if u32_at(&header, 8)? != 1 {
        return Err(invalid("unsupported segment version"));
    }
    if u64_at(&header, 12)? != id.0 {
        return Err(invalid("segment identity mismatch"));
    }
    Ok(())
}

pub(crate) fn record_len(key: &Key, value: &Value) -> usize {
    RECORD_OVERHEAD + key.as_bytes().len() + value.as_bytes().len()
}

pub(crate) fn write_record(
    out: &mut impl Write,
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
    let mut header = [0; RECORD_HEADER];
    let mut cursor = header.as_mut_slice();
    for field in [tenant.as_slice(), &key_len, &value_len] {
        cursor.write_all(field)?;
    }
    let checksum = crc(&[&header[..LENGTH_HEADER]]).to_le_bytes();
    header[LENGTH_HEADER..].copy_from_slice(&checksum);
    let header = header.as_slice();
    for part in [header, key, value] {
        out.write_all(part)?;
    }
    out.write_all(&crc(&[header, key, value]).to_le_bytes())?;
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
    remaining: u64,
    scratch_budget: usize,
) -> io::Result<Record> {
    if remaining < RECORD_HEADER as u64 {
        return Ok(Record::ShortTail);
    }
    let mut buffer = [0; RECORD_HEADER];
    let header = buffer.as_mut_slice();
    input.read_exact(header)?;
    if crc(&[&header[..LENGTH_HEADER]]) != u32_at(header, LENGTH_HEADER)? {
        return Err(invalid("bad record header checksum"));
    }
    let tenant = TenantId(u64_at(header, 0)?);
    let kl = usize::try_from(u32_at(header, 8)?).map_err(io::Error::other)?;
    let vl = usize::try_from(u32_at(header, 12)?).map_err(io::Error::other)?;
    if kl > MAX_KEY || vl > MAX_VALUE {
        return Err(invalid("record lengths exceed format limits"));
    }
    let encoded = RECORD_OVERHEAD + kl + vl;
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
    let mut checksum = [0; CHECKSUM];
    input.read_exact(&mut checksum)?;
    if crc(&[header, &key, &value]) != u32::from_le_bytes(checksum) {
        return Err(invalid("bad record checksum"));
    }
    Ok(Record::Verified(VerifiedRecord(
        tenant,
        Key::new(key).map_err(io::Error::other)?,
        Value::new(value).map_err(io::Error::other)?,
        encoded,
    )))
}

#[cfg(test)]
#[path = "../../../tests/kv-store/format.rs"]
mod tests;
