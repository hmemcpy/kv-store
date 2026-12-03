//! Exploration only: how fast is the store's byte-at-a-time CRC-32C compared
//! with faster ways to compute the same checksum? Scratch tool, not repository
//! code. All three implementations must return identical digests.
//!
//!   crc-bench

/// Verbatim copy of the checksum in crates/kv-store/src/format.rs.
mod bytewise {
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

    pub fn crc(parts: &[&[u8]]) -> u32 {
        let mut state = !0u32;
        for part in parts {
            for &byte in *part {
                state = CRC_TABLE[usize::from((state as u8) ^ byte)] ^ (state >> 8);
            }
        }
        !state
    }
}

/// The same polynomial, processed eight bytes at a time with derived tables.
mod slicing8 {
    use std::sync::OnceLock;

    fn base() -> [u32; 256] {
        let mut table = [0; 256];
        for i in 0..256 {
            let mut val = i as u32;
            for _ in 0..8 {
                val = (val >> 1) ^ (0x82f63b78 & 0u32.wrapping_sub(val & 1));
            }
            table[i] = val;
        }
        table
    }

    fn tables() -> &'static [[u32; 256]; 8] {
        static TABLES: OnceLock<[[u32; 256]; 8]> = OnceLock::new();
        TABLES.get_or_init(|| {
            let mut t = [[0u32; 256]; 8];
            t[0] = base();
            for k in 1..8 {
                for i in 0..256 {
                    let prev = t[k - 1][i];
                    t[k][i] = (prev >> 8) ^ t[0][(prev & 0xff) as usize];
                }
            }
            t
        })
    }

    pub fn crc(parts: &[&[u8]]) -> u32 {
        let t = tables();
        let mut state = !0u32;
        for part in parts {
            let mut chunks = part.chunks_exact(8);
            for chunk in &mut chunks {
                let word = u64::from_le_bytes(chunk.try_into().unwrap()) ^ state as u64;
                state = t[7][(word & 0xff) as usize]
                    ^ t[6][((word >> 8) & 0xff) as usize]
                    ^ t[5][((word >> 16) & 0xff) as usize]
                    ^ t[4][((word >> 24) & 0xff) as usize]
                    ^ t[3][((word >> 32) & 0xff) as usize]
                    ^ t[2][((word >> 40) & 0xff) as usize]
                    ^ t[1][((word >> 48) & 0xff) as usize]
                    ^ t[0][((word >> 56) & 0xff) as usize];
            }
            for &byte in chunks.remainder() {
                state = t[0][usize::from((state as u8) ^ byte)] ^ (state >> 8);
            }
        }
        !state
    }
}

fn gb_per_second(bytes: usize, seconds: f64) -> f64 {
    bytes as f64 / seconds / 1e9
}

fn main() {
    let engines: [(&str, fn(&[&[u8]]) -> u32); 3] = [
        ("store today: byte at a time", bytewise::crc),
        ("same checksum, 8 bytes at a time", slicing8::crc),
        ("crc32c crate: CPU instruction", |parts| {
            let mut state = 0u32;
            for part in parts {
                state = crc32c::crc32c_append(state, part);
            }
            state
        }),
    ];

    println!("\n## Digest check");
    for (name, crc) in engines {
        let vector = crc(&[b"123456789"]);
        println!("- {name}: CRC32C(\"123456789\") = {vector:#010x} {}",
            if vector == 0xe306_9283 { "matches the format's test vector" } else { "WRONG" });
    }
    let mut seed = 0x1234_5678_9abc_def0u64;
    let mut mismatch = 0;
    for _ in 0..2000 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let len = (seed % 5000) as usize;
        let mut data = vec![0u8; len];
        for byte in &mut data {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            *byte = (seed >> 33) as u8;
        }
        let split = (seed as usize) % (len + 1);
        let parts = [&data[..split], &data[split..]];
        let expected = (engines[0].1)(&parts);
        if engines.iter().any(|(_, crc)| crc(&parts) != expected) {
            mismatch += 1;
        }
    }
    println!("- random buffers and split points checked: {mismatch} mismatches");

    println!("\n## Speed on one CPU");
    println!("| implementation | buffer | GB/s | time per 256 KiB record | time per 1 MiB record |");
    println!("| --- | ---: | ---: | ---: | ---: |");
    let data = vec![0x5au8; 1 << 20];
    for (name, crc) in engines {
        for &size in &[64usize, 4096, 65536, 262144, 1 << 20] {
            let rounds = ((64u64 << 20) / size as u64).max(200);
            // Warm up, then keep the best of five short runs.
            for _ in 0..3 {
                std::hint::black_box(crc(&[&data[..size]]));
            }
            let mut best = f64::MAX;
            for _ in 0..5 {
                let start = std::time::Instant::now();
                let mut digest = 0u32;
                for _ in 0..rounds {
                    digest ^= crc(&[&data[..size]]);
                }
                std::hint::black_box(digest);
                let seconds = start.elapsed().as_secs_f64();
                best = best.min(seconds / rounds as f64);
            }
            let per_byte = best / size as f64;
            println!(
                "| {name} | {} | {:.2} | {:.3} ms | {:.3} ms |",
                if size >= 1 << 20 { format!("{} MiB", size >> 20) } else { format!("{size} B") },
                gb_per_second(size, best),
                per_byte * 262144.0 * 1e3,
                per_byte * (1 << 20) as f64 * 1e3,
            );
        }
    }
}
