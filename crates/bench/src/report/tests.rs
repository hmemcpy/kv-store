use super::*;

#[test]
fn nearest_rank_includes_tail_and_labels_empty_sets() -> io::Result<()> {
    let mut distribution = Distribution {
        samples: (1..=101).rev().collect(),
    };
    let mut out = Vec::new();
    distribution.write(&mut out, "range")?;
    Distribution::default().write(&mut out, "empty")?;
    let out = String::from_utf8_lossy(&out);
    assert!(out.contains("range_p50_ns=51\trange_p95_ns=96\trange_p99_ns=100\trange_p100_ns=101"));
    assert!(out.contains("empty_n=0\tempty_p50_ns=unavailable"));
    Ok(())
}
