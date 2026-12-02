use crate::wire::Wire;
use std::env;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

pub const HELP: &str = "\
kv-bench --output NEW_DIRECTORY --variant LABEL BINARY REVISION SYNC_POLICY [--variant ...]
  --mode closed|open       Default: closed
  --workload hot|distinct|read-heavy|write-heavy|max-values|large-overwrites|slow-readers|compaction
                           Default: hot
  --clients N              1..512; default 8
  --idle-clients N         Extra connected but inactive sockets; default 0
  --tenant-clients ID:COUNT[,ID:COUNT...]  Assign part of --clients to extra tenants (closed only)
  --ops N                  Measured operations per variant per trial; default 10000
  --warmup N               Warmup operations with the same arrival mode; default 1000
  --trials N               Default 4; variant order reverses each trial
  --seed N                 Default 1; same operation stream every trial
  --keys N                 Override workload's prefilled key count (distinct has none)
  --key-bytes N            Default 9 (1-byte namespace + 8-byte identifier)
  --value-bytes N          Override workload's payload size
  --write-percent N        Override workload's write mix (distinct requires 100)
  --rate N                 Open-loop average operations per second; default 1000
  --burst N                Open-loop arrivals per burst; default 1
  --slow-clients N         First N clients delay reply reads (default 1 for slow-readers, else 0)
  --slow-ms N              Delay per request on slow clients; default 100
  --timeout-ms N           Client socket timeout; default 3000
  --startup-timeout-ms N   Server readiness wait on startup/restart; default 10000
  --profile LABEL          Build profile label; default unspecified
  --evidence FILE          Copy external correctness/restart evidence into the run record
  --no-server-metrics      Do not pass --metrics-file (for servers without that option)
  --keep-data              Retain each trial's data directory after checking recovery
  --server-arg TOKEN       Append one common server option or value; repeat for each token
  --variant-arg LABEL TOKEN Append a token only for an already declared variant
  --variant-wire LABEL resp2|hex-lines  Default: resp2 (both read RESP2 replies)
  --pipeline-depth N      1..16, default 1; >1 requires closed, read-only load
";

#[derive(Debug)]
pub struct Variant {
    pub label: String,
    pub binary: PathBuf,
    pub revision: String,
    pub sync: String,
    pub args: Vec<String>,
    pub wire: Wire,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Closed,
    Open { rate: u64, burst: u64 },
}

impl Mode {
    pub fn offset(self, index: u64) -> Duration {
        match self {
            Self::Closed => Duration::ZERO,
            Self::Open { rate, burst } => {
                Duration::from_nanos(index / burst * burst * 1_000_000_000 / rate)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workload {
    Hot,
    Distinct,
    ReadHeavy,
    WriteHeavy,
    MaxValues,
    LargeOverwrites,
    SlowReaders,
    Compaction,
}

impl Workload {
    fn parse(name: &str) -> io::Result<Self> {
        match name {
            "hot" => Ok(Self::Hot),
            "distinct" => Ok(Self::Distinct),
            "read-heavy" => Ok(Self::ReadHeavy),
            "write-heavy" => Ok(Self::WriteHeavy),
            "max-values" => Ok(Self::MaxValues),
            "large-overwrites" => Ok(Self::LargeOverwrites),
            "slow-readers" => Ok(Self::SlowReaders),
            "compaction" => Ok(Self::Compaction),
            _ => Err(invalid(format!("unknown workload {name:?}"))),
        }
    }

    fn defaults(self) -> (u64, usize, u64) {
        match self {
            Self::Hot => (1, 256, 50),
            Self::Distinct => (0, 256, 100),
            Self::ReadHeavy => (1024, 256, 5),
            Self::WriteHeavy => (1024, 256, 95),
            Self::MaxValues => (1, 1 << 20, 100),
            Self::LargeOverwrites => (8, 1 << 18, 90),
            Self::SlowReaders => (1, 1 << 20, 5),
            Self::Compaction => (8, 4096, 90),
        }
    }
}

#[derive(Debug)]
pub struct Config {
    pub output: PathBuf,
    pub variants: Vec<Variant>,
    pub mode: Mode,
    pub workload: Workload,
    pub clients: usize,
    pub idle_clients: usize,
    pub tenant_clients: Vec<(u64, usize)>,
    tenant_listeners: Option<String>,
    pub pipeline_depth: usize,
    pub ops: u64,
    pub warmup: u64,
    pub trials: usize,
    pub seed: u64,
    pub keys: u64,
    pub key_bytes: usize,
    pub value_bytes: usize,
    pub write_percent: u64,
    pub slow_clients: usize,
    pub slow: Duration,
    pub timeout: Duration,
    pub startup_timeout: Duration,
    pub profile: String,
    pub evidence: Option<PathBuf>,
    pub server_metrics: bool,
    pub keep_data: bool,
    pub server_args: Vec<String>,
}

pub fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

fn next(args: &mut impl Iterator<Item = String>, flag: &str) -> io::Result<String> {
    args.next()
        .ok_or_else(|| invalid(format!("missing value for {flag}")))
}

fn server_arg(args: &mut impl Iterator<Item = String>, flag: &str) -> io::Result<String> {
    let token = next(args, flag)?;
    let name = token.split('=').next().unwrap_or(&token);
    if matches!(
        name,
        "--data-dir"
            | "--bind"
            | "--tenant"
            | "--tenant-listeners"
            | "--metrics-file"
            | "--control-dir"
    ) {
        return Err(invalid(format!("the harness owns {token}")));
    }
    Ok(token)
}

fn parse_tenants(text: &str) -> io::Result<Vec<(u64, usize)>> {
    let mut tenants = Vec::new();
    for item in text.split(',') {
        let error = || invalid(format!("invalid extra tenant assignment {item:?}"));
        let (id, count) = item.split_once(':').ok_or_else(error)?;
        let id = id.parse::<u64>().map_err(|_| error())?;
        let count = count.parse::<usize>().map_err(|_| error())?;
        if id < 2
            || !(1..=511).contains(&count)
            || tenants.iter().any(|(other, _)| *other == id)
            || tenants.len() >= 511
        {
            return Err(error());
        }
        tenants.push((id, count));
    }
    Ok(tenants)
}

fn number<T: std::str::FromStr>(
    args: &mut impl Iterator<Item = String>,
    flag: &str,
) -> io::Result<T> {
    next(args, flag)?
        .parse()
        .map_err(|_| invalid(format!("invalid number for {flag}")))
}

impl Config {
    pub fn parse() -> io::Result<Option<Self>> {
        Self::parse_args(env::args().skip(1))
    }

    fn parse_args(mut args: impl Iterator<Item = String>) -> io::Result<Option<Self>> {
        let (mut output, mut evidence) = (None, None);
        let (mut variants, mut server_args) = (Vec::new(), Vec::new());
        let (mut workload, mut open) = (Workload::Hot, false);
        let (mut clients, mut ops, mut warmup, mut trials, mut seed) = (8, 10_000, 1000, 4, 1);
        let mut idle_clients = 0;
        let mut tenant_clients = Vec::new();
        let mut pipeline_depth = 1;
        let (mut keys, mut value_bytes, mut write_percent, mut slow_clients) =
            (None, None, None, None);
        let (mut rate, mut burst, mut slow_ms, mut timeout_ms, mut key_bytes) =
            (1000, 1, 100, 3000, 9);
        let mut startup_timeout_ms = 10_000;
        let mut profile = "unspecified".to_owned();
        let (mut server_metrics, mut keep_data) = (true, false);
        while let Some(flag) = args.next() {
            match flag.as_str() {
                "--help" | "-h" => return Ok(None),
                "--output" => output = Some(PathBuf::from(next(&mut args, &flag)?)),
                "--evidence" => evidence = Some(PathBuf::from(next(&mut args, &flag)?)),
                "--no-server-metrics" => server_metrics = false,
                "--keep-data" => keep_data = true,
                "--variant" => {
                    let label = next(&mut args, &flag)?;
                    if label.is_empty()
                        || !label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                        || variants.iter().any(|other: &Variant| other.label == label)
                    {
                        return Err(invalid(
                            "variant labels must be distinct letters/digits/dashes",
                        ));
                    }
                    variants.push(Variant {
                        label,
                        binary: PathBuf::from(next(&mut args, &flag)?),
                        revision: next(&mut args, &flag)?,
                        sync: next(&mut args, &flag)?,
                        args: Vec::new(),
                        wire: Wire::default(),
                    });
                }
                "--server-arg" => server_args.push(server_arg(&mut args, &flag)?),
                "--variant-arg" | "--variant-wire" => {
                    let label = next(&mut args, &flag)?;
                    let variant =
                        variants
                            .iter_mut()
                            .find(|v| v.label == label)
                            .ok_or_else(|| {
                                invalid(format!("declare variant {label:?} before its arguments"))
                            })?;
                    if flag == "--variant-arg" {
                        variant.args.push(server_arg(&mut args, &flag)?);
                    } else {
                        variant.wire = Wire::parse(&next(&mut args, &flag)?)?;
                    }
                }
                "--mode" => match next(&mut args, &flag)?.as_str() {
                    "closed" => open = false,
                    "open" => open = true,
                    other => return Err(invalid(format!("unknown mode {other:?}"))),
                },
                "--workload" => workload = Workload::parse(&next(&mut args, &flag)?)?,
                "--profile" => profile = next(&mut args, &flag)?,
                "--clients" => clients = number(&mut args, &flag)?,
                "--idle-clients" => idle_clients = number(&mut args, &flag)?,
                "--tenant-clients" => tenant_clients = parse_tenants(&next(&mut args, &flag)?)?,
                "--pipeline-depth" => pipeline_depth = number(&mut args, &flag)?,
                "--ops" => ops = number(&mut args, &flag)?,
                "--warmup" => warmup = number(&mut args, &flag)?,
                "--trials" => trials = number(&mut args, &flag)?,
                "--seed" => seed = number(&mut args, &flag)?,
                "--keys" => keys = Some(number(&mut args, &flag)?),
                "--key-bytes" => key_bytes = number(&mut args, &flag)?,
                "--value-bytes" => value_bytes = Some(number(&mut args, &flag)?),
                "--write-percent" => write_percent = Some(number(&mut args, &flag)?),
                "--rate" => rate = number(&mut args, &flag)?,
                "--burst" => burst = number(&mut args, &flag)?,
                "--slow-clients" => slow_clients = Some(number(&mut args, &flag)?),
                "--slow-ms" => slow_ms = number(&mut args, &flag)?,
                "--timeout-ms" => timeout_ms = number(&mut args, &flag)?,
                "--startup-timeout-ms" => startup_timeout_ms = number(&mut args, &flag)?,
                _ => return Err(invalid(format!("unknown option {flag:?}"))),
            }
        }
        let (default_keys, default_bytes, default_write_percent) = workload.defaults();
        let keys = keys.unwrap_or(default_keys);
        let value_bytes = value_bytes.unwrap_or(default_bytes);
        let write_percent = write_percent.unwrap_or(default_write_percent);
        let slow_clients = slow_clients.unwrap_or(usize::from(workload == Workload::SlowReaders));
        if variants.is_empty()
            || !(1..=512).contains(&clients)
            || idle_clients > 512 - clients
            || !(1..=2_000_000).contains(&ops)
            || warmup > 2_000_000
            || !(1..=100).contains(&trials)
            || !(1..=1_000_000).contains(&rate)
            || !(1..=1_000_000).contains(&burst)
            || !(9..=1024).contains(&key_bytes)
            || value_bytes > (1 << 20)
            || keys > 2_000_000
            || write_percent > 100
            || slow_clients > clients
            || slow_ms > 60_000
            || !(1..=60_000).contains(&timeout_ms)
            || startup_timeout_ms == 0
        {
            return Err(invalid(
                "missing variant or numeric option outside supported bounds",
            ));
        }
        if workload == Workload::Distinct && (keys != 0 || write_percent != 100)
            || workload != Workload::Distinct && keys == 0
        {
            return Err(invalid(
                "distinct requires zero prefilled keys and 100% writes; other workloads require prefill",
            ));
        }
        if !(1..=16).contains(&pipeline_depth)
            || pipeline_depth > 1 && (open || write_percent != 0 || slow_clients != 0)
        {
            return Err(invalid(
                "pipelining requires depth 1..16 and closed, read-only, non-delayed clients",
            ));
        }
        if !tenant_clients.is_empty()
            && (open
                || tenant_clients
                    .iter()
                    .map(|(_, clients)| *clients)
                    .sum::<usize>()
                    >= clients)
        {
            return Err(invalid(
                "extra tenants require closed load and at least one primary client",
            ));
        }
        let tenant_listeners = (!tenant_clients.is_empty()).then(|| {
            tenant_clients
                .iter()
                .map(|(id, _)| format!("{id}=127.0.0.1:0"))
                .collect::<Vec<_>>()
                .join(",")
        });
        Ok(Some(Self {
            output: output.ok_or_else(|| invalid("--output is required"))?,
            variants,
            mode: if open {
                Mode::Open { rate, burst }
            } else {
                Mode::Closed
            },
            workload,
            clients,
            idle_clients,
            tenant_clients,
            tenant_listeners,
            pipeline_depth,
            ops,
            warmup,
            trials,
            seed,
            keys,
            key_bytes,
            value_bytes,
            write_percent,
            slow_clients,
            slow: Duration::from_millis(slow_ms),
            timeout: Duration::from_millis(timeout_ms),
            startup_timeout: Duration::from_millis(startup_timeout_ms),
            profile,
            evidence,
            server_metrics,
            keep_data,
            server_args,
        }))
    }

    pub fn server_args<'a>(&'a self, variant: &'a Variant) -> Vec<&'a str> {
        self.server_args
            .iter()
            .chain(&variant.args)
            .map(String::as_str)
            .chain(
                self.tenant_listeners
                    .as_deref()
                    .into_iter()
                    .flat_map(|value| ["--tenant-listeners", value]),
            )
            .collect()
    }
}

#[cfg(test)]
mod tests {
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
}
