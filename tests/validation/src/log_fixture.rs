//! Independent append-log encoding for replay and fault tests.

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

pub fn log(dir: &Path) -> PathBuf {
    dir.join("append.log")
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

pub fn write_log(dir: &Path, records: &[Vec<u8>]) -> Result<u64> {
    let bytes = records.concat();
    fs::write(log(dir), &bytes)?;
    Ok(u64::try_from(bytes.len())?)
}
