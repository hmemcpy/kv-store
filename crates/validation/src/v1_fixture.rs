//! Independent version-1 fixture encoding for replay and fault tests.

use crate::Result;
use std::fs;
use std::path::{Path, PathBuf};

pub fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ ((crc & 1).wrapping_neg() & 0x82f6_3b78);
        }
    }
    !crc
}

fn checksum(buffer: &mut Vec<u8>) {
    buffer.extend(crc32c(buffer).to_le_bytes());
}

pub fn segment(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("segment-{id:020}.aof"))
}

pub fn record(tenant: u64, key: &[u8], value: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = tenant.to_le_bytes().to_vec();
    bytes.extend(u32::try_from(key.len())?.to_le_bytes());
    bytes.extend(u32::try_from(value.len())?.to_le_bytes());
    checksum(&mut bytes);
    bytes.extend(key);
    bytes.extend(value);
    checksum(&mut bytes);
    Ok(bytes)
}

pub fn write_segment(dir: &Path, id: u64, version: u32, records: &[Vec<u8>]) -> Result<u64> {
    let mut bytes = b"KVSTOREA".to_vec();
    bytes.extend(version.to_le_bytes());
    bytes.extend(id.to_le_bytes());
    checksum(&mut bytes);
    for record in records {
        bytes.extend(record);
    }
    fs::write(segment(dir, id), &bytes)?;
    Ok(u64::try_from(bytes.len())?)
}

pub fn write_manifest(dir: &Path, version: u32, active: u64, sealed: &[(u64, u64)]) -> Result<()> {
    let highest = sealed
        .iter()
        .map(|entry| entry.0)
        .chain([active])
        .max()
        .ok_or("no segments")?;
    let mut bytes = b"KVSTOREM".to_vec();
    bytes.extend(version.to_le_bytes());
    bytes.extend(1_u64.to_le_bytes());
    bytes.extend(highest.to_le_bytes());
    bytes.extend(active.to_le_bytes());
    bytes.extend(u32::try_from(sealed.len())?.to_le_bytes());
    for &(id, length) in sealed {
        bytes.extend(id.to_le_bytes());
        bytes.extend(length.to_le_bytes());
    }
    checksum(&mut bytes);
    fs::write(dir.join("MANIFEST"), bytes)?;
    Ok(())
}
