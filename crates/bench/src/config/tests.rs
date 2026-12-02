use super::*;

#[test]
fn burst_times_do_not_drift_or_accumulate_roundoff() {
    let mode = Mode::Open { rate: 3, burst: 2 };
    assert_eq!(mode.offset(1), Duration::ZERO);
    assert_eq!(mode.offset(3), Duration::from_nanos(666_666_666));
    assert_eq!(mode.offset(6), Duration::from_secs(2));
}

#[test]
fn protects_harness_options_and_workload_invariants() {
    let base = "--output test --variant baseline binary sha sync";
    for extras in [
        "--server-arg --bind=0.0.0.0",
        "--variant-arg baseline --metrics-file=/tmp/metrics",
        "--variant-arg absent --experiment",
        "--variant-wire baseline json",
        "--pipeline-depth 4 --write-percent 20",
        "--pipeline-depth 4 --write-percent 0 --mode open",
        "--tenant-clients 2:4,3:4",
        "--tenant-clients 2:1,2:1",
        "--tenant-clients 2:2 --mode open",
        "--workload distinct --write-percent 0",
        "--clients 0",
    ] {
        let arguments = format!("{base} {extras}");
        assert!(Config::parse_args(arguments.split_whitespace().map(str::to_owned)).is_err());
    }
}

#[test]
fn scopes_server_tokens_without_changing_common_arguments() -> io::Result<()> {
    let args = "--output test --variant before server sha sync --variant after server sha sync \
        --variant-arg after --experiment --server-arg --queue-capacity \
        --variant-arg before --experiment --variant-arg before mutex \
        --variant-arg after snapshot --server-arg 32";
    let config = Config::parse_args(args.split_whitespace().map(str::to_owned))?
        .ok_or_else(|| invalid("expected a run configuration"))?;
    let expected =
        ["mutex", "snapshot"].map(|mode| ["--queue-capacity", "32", "--experiment", mode]);
    for (variant, args) in config.variants.iter().zip(expected) {
        assert_eq!(config.server_args(variant), args);
    }
    Ok(())
}
