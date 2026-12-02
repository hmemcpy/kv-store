#![forbid(unsafe_code)]

mod config;
mod gate;
mod load;
mod report;
mod wire;

use config::{Config, Variant};
use kv_validation::{Client, Server};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::net::SocketAddr;
use std::path::Path;
use std::process::ExitCode;
use std::time::Instant;

fn endpoints(config: &Config, server: &Server) -> std::io::Result<Vec<(SocketAddr, usize)>> {
    let extra_clients = config
        .tenant_clients
        .iter()
        .map(|(_, count)| count)
        .sum::<usize>();
    let mut endpoints = vec![(server.address(), config.clients - extra_clients)];
    for &(tenant, count) in &config.tenant_clients {
        let address = server.tenant_address(tenant).ok_or_else(|| {
            std::io::Error::other(format!("server did not announce tenant {tenant}"))
        })?;
        endpoints.push((address, count));
    }
    Ok(endpoints)
}

fn trial(
    config: &Config,
    variant: &Variant,
    dir: &Path,
    out: &mut impl Write,
) -> kv_validation::Result<f64> {
    let data = dir.join("data");
    let metrics = dir.join("metrics.json");
    let metrics_path = metrics
        .to_str()
        .ok_or_else(|| config::invalid("output path is not UTF-8"))?;
    fs::create_dir_all(&data)?;
    let binary = fs::canonicalize(&variant.binary)?;
    let server_args = config.server_args(variant);
    let mut measured_args = server_args.clone();
    if config.server_metrics {
        measured_args.extend(["--metrics-file", metrics_path]);
    }
    let start = Instant::now();
    let server =
        Server::start_with_timeout(&binary, &data, None, &measured_args, config.startup_timeout)?;
    let startup = start.elapsed();
    let addresses = endpoints(config, &server)?;
    let mut checkpoints = Vec::with_capacity(addresses.len());
    for &(address, _) in &addresses {
        checkpoints.push(load::prefill(
            config,
            variant.wire,
            &mut Client::connect(address, config.timeout)?,
        )?);
    }
    if config.warmup > 0 {
        let mut warmup = load::run(config, variant.wire, &addresses, config.warmup, true)?;
        write!(out, "\twarmup_dir={:?}", dir)?;
        let mut warmup_out = BufWriter::new(File::create(dir.join("warmup.tsv"))?);
        write!(warmup_out, "warmup")?;
        warmup.write(&mut warmup_out)?;
        writeln!(warmup_out)?;
        warmup_out.flush()?;
    }
    let (mut load, resources) = report::measure(server.pid(), || {
        load::run(config, variant.wire, &addresses, config.ops, false)
    })?;
    server.shutdown()?;
    let disk = report::command("du", &["-sb", &data.to_string_lossy()]);
    let bytes = disk
        .split_ascii_whitespace()
        .next()
        .unwrap_or(report::UNAVAILABLE);
    let start = Instant::now();
    // Don't overwrite the first process's cumulative metrics on restart.
    let restarted =
        Server::start_with_timeout(&binary, &data, None, &server_args, config.startup_timeout)?;
    let restart = start.elapsed();
    for ((address, _), (key, value)) in endpoints(config, &restarted)?.into_iter().zip(checkpoints)
    {
        load::check_checkpoint(
            variant.wire,
            &mut Client::connect(address, config.timeout)?,
            &key,
            &value,
        )?;
    }
    restarted.shutdown()?;
    if !config.keep_data {
        fs::remove_dir_all(&data)?;
    }
    let retained = if metrics.is_file() {
        metrics_path
    } else {
        report::UNAVAILABLE
    };
    write!(
        out,
        "\tstartup_ns={}\twarm_cache_restart_ns={}\tcheckpoint_restart=passed\tlogical_data_dir_bytes={bytes}\tserver_metrics={retained:?}",
        startup.as_nanos(),
        restart.as_nanos()
    )?;
    resources.server.write(out, "server")?;
    resources.generator.write(out, "generator")?;
    load.write(out)?;
    writeln!(out)?;
    Ok(load.ops_per_second())
}

fn run(config: Config) -> kv_validation::Result<()> {
    fs::create_dir(&config.output)?;
    let output = fs::canonicalize(&config.output)?;
    let mut details = report::environment(&output);
    let ticks = report::command("getconf", &["CLK_TCK"]);
    details.push_str(&format!(
        "CLK_TCK: {ticks}\nbuild profile: {:?}\n",
        config.profile
    ));
    details.push_str(&format!(
        "driver arguments: {:?}\nconfiguration:\n{config:#?}\n",
        std::env::args().collect::<Vec<_>>()
    ));
    for variant in &config.variants {
        let binary = fs::canonicalize(&variant.binary)?;
        let hash = report::command("sha256sum", &[&binary.to_string_lossy()]);
        details.push_str(&format!(
            "variant {} revision {:?}, sync policy {:?}: {hash}\n",
            variant.label, variant.revision, variant.sync
        ));
    }
    if let Some(evidence) = &config.evidence {
        fs::copy(evidence, output.join("external-evidence.txt"))?;
        details.push_str("External evidence supplied; review it against this run's revisions, guarantees and scenario before interpreting.\n");
    } else {
        details.push_str(
            "No external evidence supplied. Use these timings for driver diagnostics only.\n",
        );
    }
    details.push_str(
        "Unlisted server budgets: variant defaults; verify they match before comparing.\n",
    );
    fs::write(output.join("environment.txt"), details)?;
    for variant in &config.variants {
        let path = output.join(format!("gate-{}", variant.label));
        eprintln!("history and restart gate: {}", variant.label);
        gate::run(
            &config,
            variant.wire,
            &fs::canonicalize(&variant.binary)?,
            &path,
            &config.server_args(variant),
        )?;
    }

    let mut out = BufWriter::new(File::create(output.join("trials.tsv"))?);
    let mut throughput = vec![Vec::with_capacity(config.trials); config.variants.len()];
    for pass in 0..config.trials {
        let variants = config.variants.iter().zip(&mut throughput);
        let order: Box<dyn Iterator<Item = _>> = if pass % 2 == 0 {
            Box::new(variants)
        } else {
            Box::new(variants.rev())
        };
        for (variant, throughputs) in order {
            let dir = output.join(format!("trial-{:03}-{}", pass + 1, variant.label));
            eprintln!("trial {} of {}: {}", pass + 1, config.trials, variant.label);
            // Buffer a complete record so a failure cannot be mistaken for a successful trial.
            let mut line = Vec::new();
            write!(line, "trial={}\tvariant={}", pass + 1, variant.label)?;
            match trial(&config, variant, &dir, &mut line) {
                Ok(rate) => {
                    out.write_all(&line)?;
                    throughputs.push(rate);
                }
                Err(error) => {
                    writeln!(
                        out,
                        "trial={}\tvariant={}\tfailed={error:?}",
                        pass + 1,
                        variant.label
                    )?;
                    out.flush()?;
                    return Err(error);
                }
            }
            out.flush()?;
        }
    }
    for (variant, mut rates) in config.variants.iter().zip(throughput) {
        rates.sort_unstable_by(f64::total_cmp);
        let lo = rates.first().copied();
        let hi = rates.last().copied();
        let median = rates
            .get(rates.len() / 2)
            .zip(rates.get(rates.len().saturating_sub(1) / 2))
            .map(|(a, b)| (a + b) / 2.0);
        writeln!(
            out,
            "summary\tvariant={}\ttrials={}\tcompleted_per_s_min={}\tcompleted_per_s_median={}\tcompleted_per_s_max={}",
            variant.label,
            rates.len(),
            report::display_optional(lo),
            report::display_optional(median),
            report::display_optional(hi)
        )?;
    }
    out.flush()?;
    println!("Run records: {}", output.display());
    Ok(())
}

fn start() -> kv_validation::Result<()> {
    if let Some(config) = Config::parse()? {
        run(config)
    } else {
        print!("{}", config::HELP);
        Ok(())
    }
}

fn main() -> ExitCode {
    match start() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("kv-bench: {error}");
            ExitCode::FAILURE
        }
    }
}
