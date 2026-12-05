use crate::{Key, MAX_KEY, MAX_VALUE, TenantId, Value};
use std::io::{self, Read, Write};

const LENGTH_HEADER: usize = 16;
const CHECKSUM: usize = 4;
const RECORD_HEADER: usize = LENGTH_HEADER + CHECKSUM;
pub(crate) const RECORD_OVERHEAD: usize = 24;

pub(crate) struct VerifiedRecord {
    pub(crate) tenant: TenantId,
    pub(crate) key: Key,
    pub(crate) value: Value,
    pub(crate) encoded_bytes: usize,
}

#[cfg(test)]
impl VerifiedRecord {
    pub(crate) fn into_parts(self) -> (TenantId, Key, Value) {
        (self.tenant, self.key, self.value)
    }
    pub(crate) fn encoded_len(&self) -> usize {
        self.encoded_bytes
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

fn crc_update(mut state: u32, bytes: &[u8]) -> u32 {
    for &byte in bytes {
        state = CRC_TABLE[usize::from((state as u8) ^ byte)] ^ (state >> 8);
    }
    state
}

pub(crate) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn le_u32(bytes: &[u8]) -> io::Result<u32> {
    let array: [u8; 4] = bytes.try_into().map_err(|_| invalid("short field"))?;
    Ok(u32::from_le_bytes(array))
}

fn le_u64(bytes: &[u8]) -> io::Result<u64> {
    let array: [u8; 8] = bytes.try_into().map_err(|_| invalid("short field"))?;
    Ok(u64::from_le_bytes(array))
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
    let key_len = u32::try_from(key.len()).map_err(io::Error::other)?;
    let value_len = u32::try_from(value.len()).map_err(io::Error::other)?;
    let mut header = [0; RECORD_HEADER];
    header[0..8].copy_from_slice(&tenant.0.to_le_bytes());
    header[8..12].copy_from_slice(&key_len.to_le_bytes());
    header[12..16].copy_from_slice(&value_len.to_le_bytes());
    let header_state = crc_update(!0, &header[..LENGTH_HEADER]);
    let header_crc = (!header_state).to_le_bytes();
    header[LENGTH_HEADER..].copy_from_slice(&header_crc);
    let record_crc = !crc_update(
        crc_update(crc_update(header_state, &header_crc), key),
        value,
    );
    out.write_all(&header)?;
    out.write_all(key)?;
    out.write_all(value)?;
    out.write_all(&record_crc.to_le_bytes())?;
    Ok(())
}

pub(crate) fn byte_buffer(len: usize) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    out.try_reserve_exact(len).map_err(io::Error::other)?;
    out.resize(len, 0);
    Ok(out)
}

pub(crate) fn read_record(input: &mut impl Read, remaining: u64) -> io::Result<Record> {
    if remaining < RECORD_HEADER as u64 {
        return Ok(Record::ShortTail);
    }
    let mut header = [0; RECORD_HEADER];
    input.read_exact(&mut header)?;
    let header_state = crc_update(!0, &header[..LENGTH_HEADER]);
    if !header_state != le_u32(&header[LENGTH_HEADER..])? {
        return Err(invalid("bad record header checksum"));
    }
    let tenant = TenantId(le_u64(&header[0..8])?);
    let key_len = usize::try_from(le_u32(&header[8..12])?).map_err(io::Error::other)?;
    let value_len = usize::try_from(le_u32(&header[12..16])?).map_err(io::Error::other)?;
    if key_len > MAX_KEY || value_len > MAX_VALUE {
        return Err(invalid("record lengths exceed format limits"));
    }
    let encoded_bytes = RECORD_OVERHEAD + key_len + value_len;
    if remaining < encoded_bytes as u64 {
        return Ok(Record::ShortTail);
    }
    let mut key = byte_buffer(key_len)?;
    let mut value = byte_buffer(value_len)?;
    input.read_exact(&mut key)?;
    input.read_exact(&mut value)?;
    let mut checksum = [0; CHECKSUM];
    input.read_exact(&mut checksum)?;
    let record_crc = !crc_update(
        crc_update(crc_update(header_state, &header[LENGTH_HEADER..]), &key),
        &value,
    );
    if record_crc != u32::from_le_bytes(checksum) {
        return Err(invalid("bad record checksum"));
    }
    Ok(Record::Verified(VerifiedRecord {
        tenant,
        key: Key::new(key).map_err(io::Error::other)?,
        value: Value::new(value).map_err(io::Error::other)?,
        encoded_bytes,
    }))
}

#[cfg(test)]
fn crc(parts: &[&[u8]]) -> u32 {
    let mut state = !0u32;
    for part in parts {
        state = crc_update(state, part);
    }
    !state
}

#[cfg(test)]
fn u32_at(bytes: &[u8], offset: usize) -> io::Result<u32> {
    le_u32(
        bytes
            .get(offset..offset + 4)
            .ok_or_else(|| invalid("short field"))?,
    )
}

#[cfg(test)]
#[path = "../../../tests/kv-store/format.rs"]
mod tests;
